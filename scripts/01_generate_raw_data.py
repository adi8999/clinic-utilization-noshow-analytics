#!/usr/bin/env python3
"""
01_generate_raw_data.py
=======================

Phase 1 - Realistic multi-table raw data generation.

Simulates the operational extract of a multi-specialty medical group
(4 clinics, 26 doctors, 6 specialties, ~18 months of history plus a
forward-booked schedule) and writes five *deliberately messy* CSV files
to ``data/raw/``:

    raw_clinics.csv       raw_doctors.csv       raw_patients.csv
    raw_appointments.csv  raw_billing.csv

Design principles
-----------------
* **Reproducible** - one seed drives numpy and Faker.
* **Causal, not random** - no-show outcomes come from an explicit logistic
  data-generating process (lead time, SMS reminder, new vs. returning
  patient, Monday-AM / Friday-PM, specialty, insurance, distance, a latent
  patient propensity ...). The intercept is calibrated by bisection so the
  overall no-show rate lands on target.
* **Capacity-aware** - appointments are drawn into real doctor slots
  (working weekdays x daily slot capacity, minus holidays and vacations),
  so utilisation metrics downstream are meaningful.
* **Messy on purpose** - duplicates, mixed date formats, inconsistent
  casing / whitespace / boolean encodings, nulls, logical anomalies,
  orphan and unbilled records are injected *after* the clean "ground
  truth" is produced, and every injection is counted in
  ``data/raw/_generation_manifest.json`` so the ETL audit can reconcile.

Usage
-----
    python scripts/01_generate_raw_data.py [--seed 42] [--out-dir data/raw]
"""
from __future__ import annotations

import argparse
import json
import logging
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

# ---------------------------------------------------------------------------
# Global configuration
# ---------------------------------------------------------------------------
SEED = 42
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"

DATA_START = pd.Timestamp("2025-06-01")          # first appointment date
SNAPSHOT_DATE = pd.Timestamp("2026-11-30")       # extract date ("today")
SNAPSHOT_END = SNAPSHOT_DATE + pd.Timedelta(hours=23, minutes=59, seconds=59)
HORIZON_END = pd.Timestamp("2026-12-31")         # forward-booked schedule
EXISTING_PATIENT_REG_WINDOW = ("2012-01-01", "2024-12-31")

N_PATIENTS = 16_000
TARGET_NOSHOW_RATE = 0.175      # share of ALL historical scheduled appts
CLINIC_OPEN_HOUR = 8
NO_SHOW_FEE = 50.0

# US federal holidays (+ day after Thanksgiving) on which clinics close.
HOLIDAYS = pd.to_datetime([
    "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27", "2025-11-28",
    "2025-12-25", "2026-01-01", "2026-01-19", "2026-02-16", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-11-27",
    "2026-12-25",
])

# Messiness rates -----------------------------------------------------------
DUPLICATE_RATE = 0.025          # duplicated appointment rows
BOOKING_ANOMALY_RATE = 0.004    # booking_timestamp > appointment_date
BILLING_ANOMALY_RATE = 0.005    # billed_amount <= 0 on completed visits
UNBILLED_RATE = 0.012           # completed visits with no bill (leakage)
N_ORPHAN_BILLS = 30             # bills pointing at unknown appointments
BILL_DUPLICATE_RATE = 0.003
PATIENT_DUPLICATE_RATE = 0.005
MISSING_SMS_RATE = 0.06
MISSING_CHANNEL_RATE = 0.05
MISSING_DISTANCE_RATE = 0.08
SLASH_DATE_RATE = 0.30          # share of dates written DD/MM/YYYY

log = logging.getLogger("generate_raw_data")


# ---------------------------------------------------------------------------
# Domain profiles
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class SpecialtyProfile:
    """Operational and behavioural parameters for one specialty."""

    days_per_week: int
    slot_capacity: int
    fee_range: tuple[float, float]
    cost_range: tuple[float, float]
    lead_median_days: float
    base_fill: float
    noshow_effect: float          # logit shift vs. reference
    is_primary_care: bool


SPECIALTIES: dict[str, SpecialtyProfile] = {
    "General Practice": SpecialtyProfile(4, 14, (110, 150), (95, 125), 3, 0.90, 0.55, True),
    "Pediatrics": SpecialtyProfile(3, 14, (120, 160), (100, 130), 4, 0.89, 0.30, True),
    "Dermatology": SpecialtyProfile(2, 12, (180, 240), (150, 190), 18, 0.88, 0.05, False),
    "Obstetrics & Gynecology": SpecialtyProfile(2, 10, (200, 260), (160, 200), 14, 0.87, -0.05, False),
    "Orthopedics": SpecialtyProfile(2, 10, (240, 300), (190, 230), 12, 0.88, -0.15, False),
    "Cardiology": SpecialtyProfile(2, 8, (280, 360), (220, 270), 21, 0.90, -0.50, False),
}

# clinic_id, name, city, operating_hours_per_day, exam_rooms
CLINICS = [
    ("C01", "Downtown Medical Center", "Austin", 10, 14),
    ("C02", "Lakeside Family Clinic", "Round Rock", 9, 10),
    ("C03", "Westgate Specialty Center", "Cedar Park", 10, 9),
    ("C04", "Riverside Community Health", "Pflugerville", 8, 5),
]

# Patient catchment profile per clinic (hidden drivers of performance).
CLINIC_CATCHMENT = {
    "C01": {"share": 0.34, "distance_median_km": 7.0, "medicaid_boost": 0.00},
    "C02": {"share": 0.25, "distance_median_km": 9.0, "medicaid_boost": 0.02},
    "C03": {"share": 0.23, "distance_median_km": 11.0, "medicaid_boost": 0.00},
    "C04": {"share": 0.18, "distance_median_km": 15.0, "medicaid_boost": 0.15},
}

# Doctor roster: clinic -> specialties (one entry per doctor). 26 doctors.
ROSTER = {
    "C01": ["General Practice"] * 2 + ["Pediatrics", "Dermatology"]
    + ["Obstetrics & Gynecology"] * 2 + ["Orthopedics"] * 2 + ["Cardiology"] * 2,
    "C02": ["General Practice"] * 2 + ["Pediatrics", "Dermatology",
                                       "Obstetrics & Gynecology", "Orthopedics",
                                       "Cardiology"],
    "C03": ["General Practice", "Pediatrics", "Dermatology",
            "Obstetrics & Gynecology", "Orthopedics", "Cardiology"],
    "C04": ["General Practice", "Pediatrics", "Dermatology"],
}

CHANNELS = ["Phone", "Online Portal", "Mobile App", "Referral", "Walk-In"]
CHANNEL_P_PRIMARY = [0.42, 0.27, 0.16, 0.03, 0.12]
CHANNEL_P_SPECIALIST = [0.42, 0.22, 0.11, 0.25, 0.00]

APPT_TYPES = ["New Consultation", "Follow-Up", "Routine Check-Up",
              "Procedure", "Urgent Care"]
TYPE_LEAD_MULTIPLIER = {"New Consultation": 1.0, "Follow-Up": 1.6,
                        "Routine Check-Up": 1.3, "Procedure": 1.5,
                        "Urgent Care": 0.3}
TYPE_BILL_MULTIPLIER = {"New Consultation": 1.25, "Follow-Up": 0.80,
                        "Routine Check-Up": 1.00, "Procedure": 2.10,
                        "Urgent Care": 1.15}

INSURANCE_TYPES = ["Commercial", "Medicare", "Medicaid", "Self-Pay"]
INSURANCE_COVERAGE = {"Commercial": 0.80, "Medicare": 0.80,
                      "Medicaid": 0.97, "Self-Pay": 0.00}
PAYMENT_STATUSES = ["Paid", "Pending", "Partially Paid", "Denied", "Written Off"]
PAYMENT_P = {
    "Commercial": [0.82, 0.07, 0.05, 0.04, 0.02],
    "Medicare": [0.85, 0.07, 0.03, 0.04, 0.01],
    "Medicaid": [0.72, 0.10, 0.04, 0.11, 0.03],
    "Self-Pay": [0.62, 0.10, 0.12, 0.00, 0.16],
}

AGE_GROUPS = [(2, 17), (18, 34), (35, 49), (50, 64), (65, 90)]
AGE_GROUP_P = [0.22, 0.21, 0.20, 0.20, 0.17]

# ---------------------------------------------------------------------------
# No-show data-generating process (logit-scale effects)
# ---------------------------------------------------------------------------
LEAD_EFFECTS = [  # (min_days, max_days, effect)
    (0, 0, -0.90), (1, 3, -0.35), (4, 7, 0.00), (8, 14, 0.30),
    (15, 30, 0.85), (31, 10_000, 1.10),
]
NO_SMS_EFFECT = 0.55            # applies only when lead >= 1 day
FIRST_VISIT_EFFECT = 0.45
MONDAY_AM_EFFECT = 0.35
FRIDAY_PM_EFFECT = 0.40
DOW_EFFECT = {0: 0.05, 1: -0.05, 2: -0.10, 3: 0.00, 4: 0.05}
AGE_EFFECTS = [(0, 17, 0.05), (18, 34, 0.35), (35, 49, 0.10),
               (50, 64, -0.15), (65, 200, -0.35)]
INSURANCE_EFFECT = {"Commercial": -0.15, "Medicare": -0.20,
                    "Medicaid": 0.35, "Self-Pay": 0.40}
CHANNEL_EFFECT = {"Phone": 0.0, "Online Portal": 0.15, "Mobile App": 0.05,
                  "Referral": -0.25, "Walk-In": -2.0}
TYPE_EFFECT = {"New Consultation": 0.0, "Follow-Up": 0.10,
               "Routine Check-Up": 0.15, "Procedure": -0.45,
               "Urgent Care": -0.60}
MONTH_EFFECT = {12: 0.15, 7: 0.10, 8: 0.10, 1: 0.05}
DISTANCE_EFFECTS = [(20, 40, 0.25), (40, 10_000, 0.40)]


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def sigmoid(x: np.ndarray) -> np.ndarray:
    """Numerically stable logistic function."""
    return 1.0 / (1.0 + np.exp(-x))


def banded_effect(values: np.ndarray, bands: list[tuple[float, float, float]]) -> np.ndarray:
    """Map numeric values to additive effects using inclusive [lo, hi] bands."""
    out = np.zeros(len(values), dtype=float)
    for lo, hi, eff in bands:
        out[(values >= lo) & (values <= hi)] = eff
    return out


def lead_bucket(days: pd.Series) -> pd.Series:
    """Business lead-time buckets (used for the generation summary only)."""
    return pd.cut(days, bins=[-1, 0, 3, 7, 14, np.inf],
                  labels=["Same-Day", "1-3d", "4-7d", "8-14d", "15+d"])


def mixed_date_format(dates: pd.Series, rng: np.random.Generator,
                      with_time: bool = False) -> pd.Series:
    """Render datetimes as a mix of ISO and DD/MM/YYYY strings."""
    if with_time:
        iso = dates.dt.strftime("%Y-%m-%d %H:%M:%S")
        slash = dates.dt.strftime("%d/%m/%Y %H:%M")
    else:
        iso = dates.dt.strftime("%Y-%m-%d")
        slash = dates.dt.strftime("%d/%m/%Y")
    use_slash = rng.random(len(dates)) < SLASH_DATE_RATE
    return pd.Series(np.where(use_slash, slash, iso), index=dates.index)


def messy_casing(values: pd.Series, rng: np.random.Generator,
                 p_lower: float = 0.07, p_upper: float = 0.06,
                 p_trailing: float = 0.05) -> pd.Series:
    """Randomly lower-case, upper-case, or pad categorical strings."""
    out = values.astype(object).copy()
    notna = out.notna().to_numpy()
    u = rng.random(len(out))
    lower = notna & (u < p_lower)
    upper = notna & (u >= p_lower) & (u < p_lower + p_upper)
    trail = notna & (rng.random(len(out)) < p_trailing)
    out[lower] = out[lower].str.lower()
    out[upper] = out[upper].str.upper()
    out[trail] = out[trail] + rng.choice([" ", "  ", "\t"], size=trail.sum())
    return out


# ---------------------------------------------------------------------------
# Dimension builders
# ---------------------------------------------------------------------------
def build_clinics() -> pd.DataFrame:
    """Clinic master data."""
    return pd.DataFrame(CLINICS, columns=["clinic_id", "clinic_name", "city",
                                          "operating_hours_per_day",
                                          "exam_rooms"])


def build_doctors(rng: np.random.Generator, fake: Faker) -> pd.DataFrame:
    """Doctor master data with costs, fees, capacity and working weekdays."""
    rows, used_names, n = [], set(), 0
    for clinic_id, specialties in ROSTER.items():
        for spec in specialties:
            n += 1
            prof = SPECIALTIES[spec]
            name = f"Dr. {fake.first_name()} {fake.last_name()}"
            while name in used_names:
                name = f"Dr. {fake.first_name()} {fake.last_name()}"
            used_names.add(name)
            weekdays = sorted(rng.choice(5, size=prof.days_per_week, replace=False))
            rows.append({
                "doctor_id": f"D{n:03d}",
                "doctor_name": name,
                "specialty": spec,
                "clinic_id": clinic_id,
                "hourly_cost": float(round(rng.uniform(*prof.cost_range), 2)),
                "consult_fee": float(5 * round(rng.uniform(*prof.fee_range) / 5)),
                "daily_slot_capacity": prof.slot_capacity,
                "working_days": "|".join(
                    ["Mon", "Tue", "Wed", "Thu", "Fri"][d] for d in weekdays),
                "weekday_idx": weekdays,       # internal, dropped on export
            })
    return pd.DataFrame(rows)


def build_patients(rng: np.random.Generator) -> pd.DataFrame:
    """Patient master data plus hidden behavioural attributes (prefixed _)."""
    n = N_PATIENTS
    grp = rng.choice(len(AGE_GROUPS), size=n, p=AGE_GROUP_P)
    lo = np.array([AGE_GROUPS[g][0] for g in grp])
    hi = np.array([AGE_GROUPS[g][1] for g in grp])
    age = rng.integers(lo, hi + 1)
    dob = (SNAPSHOT_DATE
           - pd.to_timedelta(age * 365.25, unit="D")
           - pd.to_timedelta(rng.integers(0, 365, size=n), unit="D")).normalize()

    gender = rng.choice(["F", "M", "U"], size=n, p=[0.52, 0.47, 0.01])

    clinic_ids = list(CLINIC_CATCHMENT)
    home = rng.choice(clinic_ids, size=n,
                      p=[CLINIC_CATCHMENT[c]["share"] for c in clinic_ids])
    medicaid_boost = np.array([CLINIC_CATCHMENT[c]["medicaid_boost"] for c in home])

    insurance = np.empty(n, dtype=object)
    u = rng.random(n)
    for i in range(n):
        if age[i] >= 65:
            p = [0.10, 0.85, 0.00, 0.05]
        elif age[i] < 18:
            p = [0.55 - medicaid_boost[i], 0.0, 0.40 + medicaid_boost[i], 0.05]
        else:
            p = [0.64 - medicaid_boost[i], 0.0, 0.24 + medicaid_boost[i], 0.12]
        insurance[i] = INSURANCE_TYPES[int(np.searchsorted(np.cumsum(p), u[i]))]

    dist_median = np.array([CLINIC_CATCHMENT[c]["distance_median_km"] for c in home])
    distance = np.clip(rng.lognormal(np.log(dist_median), 0.7), 0.3, 120).round(1)

    p_opt = np.where(age >= 65, 0.62, np.where((age >= 18) & (age <= 34), 0.82, 0.74))
    sms_opt_in = rng.random(n) < p_opt

    # Latent no-show propensity: most patients near 0, ~6% chronic no-showers.
    latent = rng.normal(0, 0.55, size=n) + np.where(rng.random(n) < 0.06, 1.1, 0.0)
    engagement = rng.lognormal(0, 1.0, size=n)          # visit frequency weight
    is_new = rng.random(n) < 0.40                        # joins practice in-window

    return pd.DataFrame({
        "patient_id": [f"P{i:06d}" for i in range(1, n + 1)],
        "dob": dob,
        "gender": gender,
        "insurance_type": insurance,
        "distance_km": distance,
        "sms_opt_in": sms_opt_in,
        "_age": age,
        "_home_clinic": home,
        "_latent": latent,
        "_engagement": engagement,
        "_is_new": is_new,
    })


# ---------------------------------------------------------------------------
# Appointment generation
# ---------------------------------------------------------------------------
def seasonal_fill_adjustment(month: int, dow: int, primary_care: bool) -> float:
    """Demand seasonality (flu season, summer, holidays) and weekday effects."""
    if primary_care:
        adj = {1: 0.06, 2: 0.05, 8: 0.03, 10: 0.03, 11: 0.03,
               7: -0.05, 12: -0.04}.get(month, 0.0)
    else:
        adj = {1: 0.02, 7: -0.03, 12: -0.05}.get(month, 0.0)
    return adj + {0: 0.03, 4: -0.03}.get(dow, 0.0)


def build_slot_calendar(doctors: pd.DataFrame, clinics: pd.DataFrame,
                        rng: np.random.Generator) -> pd.DataFrame:
    """Draw booked slots from each doctor's real capacity calendar."""
    biz_days = pd.bdate_range(DATA_START, HORIZON_END)
    biz_days = biz_days[~biz_days.isin(HOLIDAYS)]
    hours = clinics.set_index("clinic_id")["operating_hours_per_day"]

    frames = []
    for doc in doctors.itertuples(index=False):
        prof = SPECIALTIES[doc.specialty]
        days = biz_days[biz_days.dayofweek.isin(doc.weekday_idx)]
        # ~3 one-week vacation blocks per doctor over the window.
        vac_starts = rng.choice(days.to_numpy(), size=3, replace=False)
        on_vac = np.zeros(len(days), dtype=bool)
        for start in vac_starts:
            on_vac |= (days >= start) & (days < start + np.timedelta64(7, "D"))
        days = days[~on_vac]

        cap = doc.daily_slot_capacity
        slot_minutes = int((hours[doc.clinic_id] * 60 // cap) // 5 * 5)
        for day in days:
            fill = prof.base_fill + seasonal_fill_adjustment(
                day.month, day.dayofweek, prof.is_primary_care)
            fill = float(np.clip(fill + rng.normal(0, 0.04), 0.55, 0.99))
            n_booked = rng.binomial(cap, fill)
            if n_booked == 0:
                continue
            idx = np.sort(rng.choice(cap, size=n_booked, replace=False))
            frames.append(pd.DataFrame({
                "doctor_id": doc.doctor_id,
                "clinic_id": doc.clinic_id,
                "specialty": doc.specialty,
                "appointment_date": day,
                "slot_start": day + pd.Timedelta(hours=CLINIC_OPEN_HOUR)
                + pd.to_timedelta(idx * slot_minutes, unit="min"),
            }))
    slots = pd.concat(frames, ignore_index=True)
    log.info("Booked slots drawn from capacity calendar: %s", f"{len(slots):,}")
    return slots


def patient_weights(patients: pd.DataFrame, specialty: str) -> np.ndarray:
    """Eligibility and affinity weights of patients for a specialty."""
    age = patients["_age"].to_numpy()
    female = patients["gender"].to_numpy() == "F"
    w = patients["_engagement"].to_numpy().copy()
    if specialty == "Pediatrics":
        w *= age < 18
    elif specialty == "Obstetrics & Gynecology":
        w *= female & (age >= 16) & (age <= 60)
    elif specialty == "Cardiology":
        w *= (age >= 30) * (age / 40.0) ** 2
    elif specialty == "Dermatology":
        w *= age >= 10
    elif specialty == "Orthopedics":
        w *= (age >= 12) * (0.6 + age / 60.0)
    else:  # General Practice
        w *= np.where(age < 18, 0.5, 1.0)
    return w


def assign_patients(slots: pd.DataFrame, patients: pd.DataFrame,
                    rng: np.random.Generator) -> pd.DataFrame:
    """Assign a patient to every slot honouring eligibility and home clinic."""
    home = patients["_home_clinic"].to_numpy()
    patient_idx = np.empty(len(slots), dtype=int)
    for (clinic_id, spec), grp in slots.groupby(["clinic_id", "specialty"]):
        w = patient_weights(patients, spec) * np.where(home == clinic_id, 6.0, 1.0)
        patient_idx[grp.index.to_numpy()] = rng.choice(
            len(patients), size=len(grp), p=w / w.sum())
    out = slots.copy()
    out["patient_idx"] = patient_idx
    out = out.sort_values(["slot_start", "doctor_id"]).reset_index(drop=True)
    out["visit_seq"] = out.groupby("patient_idx").cumcount()
    out["is_first_visit"] = (out["visit_seq"] == 0) & \
        patients["_is_new"].to_numpy()[out["patient_idx"]]
    return out


def assign_booking_attributes(appts: pd.DataFrame, patients: pd.DataFrame,
                              rng: np.random.Generator) -> pd.DataFrame:
    """Channel, appointment type, lead time, booking timestamp, SMS reminder."""
    a = appts.copy()
    n = len(a)
    primary = a["specialty"].map(lambda s: SPECIALTIES[s].is_primary_care).to_numpy()

    # Booking channel
    u = rng.random(n)
    cp_primary, cp_spec = np.cumsum(CHANNEL_P_PRIMARY), np.cumsum(CHANNEL_P_SPECIALIST)
    ch_idx = np.where(primary, np.searchsorted(cp_primary, u),
                      np.searchsorted(cp_spec, u))
    a["booking_channel"] = np.array(CHANNELS)[np.minimum(ch_idx, len(CHANNELS) - 1)]
    walk_in = a["booking_channel"].to_numpy() == "Walk-In"

    # Appointment type
    first = a["is_first_visit"].to_numpy()
    appt_type = np.empty(n, dtype=object)
    p_ret_primary = [0.12, 0.45, 0.40, 0.03, 0.00]
    p_ret_spec = [0.10, 0.50, 0.20, 0.20, 0.00]
    for i in range(n):
        if walk_in[i]:
            appt_type[i] = "Urgent Care" if (first[i] or rng.random() < 0.7) \
                else "Routine Check-Up"
        elif first[i]:
            appt_type[i] = "New Consultation" if rng.random() < 0.85 else "Routine Check-Up"
        else:
            appt_type[i] = rng.choice(APPT_TYPES, p=p_ret_primary if primary[i] else p_ret_spec)
    a["appointment_type"] = appt_type

    # Lead time (days between booking and appointment)
    median = a["specialty"].map(lambda s: SPECIALTIES[s].lead_median_days).to_numpy()
    mult = a["appointment_type"].map(TYPE_LEAD_MULTIPLIER).to_numpy()
    lead = 1 + np.round(rng.lognormal(np.log(median * mult), 0.8))
    same_day = rng.random(n) < np.where(primary, 0.10, 0.03)
    lead = np.where(walk_in | same_day, 0, np.minimum(lead, 120)).astype(int)
    a["lead_days_true"] = lead

    # Booking timestamp
    slot = a["slot_start"]
    booking_hour = rng.choice(np.arange(7, 22), size=n,
                              p=np.array([4, 8, 9, 9, 8, 7, 7, 7, 7, 6, 6, 6, 5, 3, 2], float) / 94)
    booking_ts = (slot.dt.normalize() - pd.to_timedelta(lead, unit="D")
                  + pd.to_timedelta(booking_hour, unit="h")
                  + pd.to_timedelta(rng.integers(0, 3600, size=n), unit="s"))
    same_ts = slot - pd.to_timedelta(rng.integers(10 * 60, 180 * 60, size=n), unit="s")
    a["booking_timestamp"] = booking_ts.where(lead > 0, same_ts)

    # SMS reminder: needs opt-in and >=1 day lead; system sends ~90% of time.
    opt_in = patients["sms_opt_in"].to_numpy()[a["patient_idx"]]
    a["sms_reminder_sent"] = opt_in & (lead >= 1) & (rng.random(n) < 0.90)
    return a


def simulate_outcomes(appts: pd.DataFrame, patients: pd.DataFrame,
                      rng: np.random.Generator) -> tuple[pd.DataFrame, float]:
    """Draw appointment status from a calibrated logistic DGP."""
    a = appts.copy()
    pi = a["patient_idx"].to_numpy()
    lead = a["lead_days_true"].to_numpy()
    slot = a["slot_start"]
    dow, hour, month = slot.dt.dayofweek.to_numpy(), slot.dt.hour.to_numpy(), slot.dt.month.to_numpy()
    first = a["is_first_visit"].to_numpy()

    eta = (
        a["specialty"].map(lambda s: SPECIALTIES[s].noshow_effect).to_numpy()
        + banded_effect(lead, LEAD_EFFECTS)
        + np.where((lead >= 1) & ~a["sms_reminder_sent"].to_numpy(), NO_SMS_EFFECT, 0.0)
        + np.where(first, FIRST_VISIT_EFFECT, 0.0)
        + np.where((dow == 0) & (hour < 12), MONDAY_AM_EFFECT, 0.0)
        + np.where((dow == 4) & (hour >= 12), FRIDAY_PM_EFFECT, 0.0)
        + pd.Series(dow).map(DOW_EFFECT).to_numpy()
        + banded_effect(patients["_age"].to_numpy()[pi], AGE_EFFECTS)
        + patients["insurance_type"].map(INSURANCE_EFFECT).to_numpy()[pi]
        + banded_effect(patients["distance_km"].to_numpy()[pi], DISTANCE_EFFECTS)
        + a["booking_channel"].map(CHANNEL_EFFECT).to_numpy()
        + a["appointment_type"].map(TYPE_EFFECT).to_numpy()
        + pd.Series(month).map(MONTH_EFFECT).fillna(0.0).to_numpy()
        + patients["_latent"].to_numpy()[pi]
    )

    p_cancel_adv = np.where(lead < 2, 0.0,
                            0.045 + 0.04 * (lead >= 15) + 0.03 * (lead >= 31))
    p_cancel_sd = np.where(lead == 0, 0.01,
                           0.035 + 0.01 * (dow == 0) + 0.01 * first)

    # Calibrate the intercept on the historical window only.
    hist = (a["appointment_date"] <= SNAPSHOT_DATE).to_numpy()
    keep = (1 - p_cancel_adv[hist]) * (1 - p_cancel_sd[hist])
    lo, hi = -8.0, 4.0
    for _ in range(60):
        mid = (lo + hi) / 2
        if np.mean(keep * sigmoid(mid + eta[hist])) < TARGET_NOSHOW_RATE:
            lo = mid
        else:
            hi = mid
    intercept = (lo + hi) / 2
    p_noshow = sigmoid(intercept + eta)

    u1, u2, u3 = rng.random(len(a)), rng.random(len(a)), rng.random(len(a))
    status = np.where(u1 < p_cancel_adv, "Cancelled_Advance",
                      np.where(u2 < p_cancel_sd, "Cancelled_Same_Day",
                               np.where(u3 < p_noshow, "No-Show", "Completed")))
    status = np.where(hist, status, "Scheduled")
    a["status"] = status
    a["_p_noshow_true"] = p_noshow
    return a, intercept


def build_appointments(doctors: pd.DataFrame, clinics: pd.DataFrame,
                       patients: pd.DataFrame,
                       rng: np.random.Generator) -> tuple[pd.DataFrame, float]:
    """End-to-end clean ('ground truth') appointment table."""
    slots = build_slot_calendar(doctors, clinics, rng)
    appts = assign_patients(slots, patients, rng)
    appts = assign_booking_attributes(appts, patients, rng)

    # Forward-booked schedule: keep only future slots already booked at snapshot.
    future_unbooked = (appts["appointment_date"] > SNAPSHOT_DATE) & \
        (appts["booking_timestamp"] > SNAPSHOT_END)
    appts = appts.loc[~future_unbooked].reset_index(drop=True)
    # Recompute first-visit flag after dropping unbooked future slots.
    appts["visit_seq"] = appts.groupby("patient_idx").cumcount()
    appts["is_first_visit"] = (appts["visit_seq"] == 0) & \
        patients["_is_new"].to_numpy()[appts["patient_idx"]]

    appts, intercept = simulate_outcomes(appts, patients, rng)

    appts = appts.sort_values("booking_timestamp").reset_index(drop=True)
    appts["appointment_id"] = [f"APT{i:07d}" for i in range(1, len(appts) + 1)]
    appts["patient_id"] = patients["patient_id"].to_numpy()[appts["patient_idx"]]
    return appts, intercept


def finalize_registration_dates(patients: pd.DataFrame, appts: pd.DataFrame,
                                rng: np.random.Generator) -> pd.DataFrame:
    """Existing patients registered pre-window; new ones just before 1st booking."""
    p = patients.copy()
    lo, hi = (pd.Timestamp(d) for d in EXISTING_PATIENT_REG_WINDOW)
    span = (hi - lo).days
    reg = lo + pd.to_timedelta(rng.integers(0, span + 1, size=len(p)), unit="D")
    # A patient cannot register before birth (newborns register within 30 days).
    earliest = p["dob"] + pd.to_timedelta(rng.integers(0, 31, size=len(p)), unit="D")
    reg = pd.DatetimeIndex(np.maximum(reg.to_numpy(), earliest.to_numpy()))

    first_booking = appts.groupby("patient_idx")["booking_timestamp"].min()
    new_mask = p["_is_new"].to_numpy()
    fb = pd.Series(pd.NaT, index=p.index, dtype="datetime64[ns]")
    fb.loc[first_booking.index] = first_booking.to_numpy()
    new_with_visit = new_mask & fb.notna().to_numpy()
    new_without = new_mask & fb.isna().to_numpy()

    reg = reg.to_numpy().copy()
    reg[new_with_visit] = (fb[new_with_visit].dt.normalize()
                           - pd.to_timedelta(rng.integers(0, 15, new_with_visit.sum()),
                                             unit="D")).to_numpy()
    window_days = (SNAPSHOT_DATE - DATA_START).days
    reg[new_without] = (DATA_START + pd.to_timedelta(
        rng.integers(0, window_days, new_without.sum()), unit="D")).to_numpy()
    p["registration_date"] = pd.to_datetime(reg)
    return p


# ---------------------------------------------------------------------------
# Billing
# ---------------------------------------------------------------------------
def build_billing(appts: pd.DataFrame, doctors: pd.DataFrame,
                  patients: pd.DataFrame,
                  rng: np.random.Generator) -> tuple[pd.DataFrame, int]:
    """Bills for completed visits (+ no-show fees); some visits never billed."""
    fee = doctors.set_index("doctor_id")["consult_fee"]
    ins_map = patients.set_index("patient_id")["insurance_type"]

    completed = appts.loc[appts["status"] == "Completed"].copy()
    unbilled = rng.random(len(completed)) < UNBILLED_RATE
    n_unbilled = int(unbilled.sum())
    completed = completed.loc[~unbilled]

    ins = completed["patient_id"].map(ins_map).to_numpy()
    billed = (completed["doctor_id"].map(fee).to_numpy()
              * completed["appointment_type"].map(TYPE_BILL_MULTIPLIER).to_numpy()
              * rng.normal(1.0, 0.08, len(completed))).round(2)
    coverage = pd.Series(ins).map(INSURANCE_COVERAGE).to_numpy()
    covered = (billed * coverage).round(2)
    copay = (billed - covered).round(2)

    pay_status = np.array([rng.choice(PAYMENT_STATUSES, p=PAYMENT_P[i]) for i in ins],
                          dtype=object)
    recent = (completed["appointment_date"] > SNAPSHOT_DATE - pd.Timedelta(days=30)).to_numpy()
    pay_status[recent & (rng.random(len(completed)) < 0.45)] = "Pending"
    covered = np.where(pay_status == "Denied", 0.0, covered)

    visit_bills = pd.DataFrame({
        "appointment_id": completed["appointment_id"].to_numpy(),
        "appointment_date": completed["appointment_date"].to_numpy(),
        "billed_amount": billed, "insurance_covered": covered,
        "patient_copay": copay, "payment_status": pay_status,
    })

    noshows = appts.loc[appts["status"] == "No-Show"]
    noshows = noshows.loc[rng.random(len(noshows)) < 0.35]
    fee_bills = pd.DataFrame({
        "appointment_id": noshows["appointment_id"].to_numpy(),
        "appointment_date": noshows["appointment_date"].to_numpy(),
        "billed_amount": NO_SHOW_FEE, "insurance_covered": 0.0,
        "patient_copay": NO_SHOW_FEE,
        "payment_status": rng.choice(["Paid", "Pending", "Written Off"],
                                     size=len(noshows), p=[0.25, 0.25, 0.50]),
    })

    bills = (pd.concat([visit_bills, fee_bills], ignore_index=True)
             .sort_values(["appointment_date", "appointment_id"])
             .drop(columns="appointment_date").reset_index(drop=True))
    bills.insert(0, "bill_id", [f"B{i:07d}" for i in range(1, len(bills) + 1)])
    return bills, n_unbilled


# ---------------------------------------------------------------------------
# Messiness injection
# ---------------------------------------------------------------------------
def messify_clinics(clinics: pd.DataFrame) -> pd.DataFrame:
    out = clinics.copy()
    out.loc[[1, 3], "clinic_name"] = out.loc[[1, 3], "clinic_name"] + "  "
    out.loc[2, "city"] = out.loc[2, "city"].upper()
    return out


def messify_doctors(doctors: pd.DataFrame, rng: np.random.Generator) -> pd.DataFrame:
    out = doctors.drop(columns="weekday_idx").copy()
    out["specialty"] = messy_casing(out["specialty"], rng, 0.10, 0.05, 0.15)
    out["doctor_name"] = messy_casing(out["doctor_name"], rng, 0.0, 0.0, 0.15)
    fee_as_text = rng.random(len(out)) < 0.20
    out["consult_fee"] = out["consult_fee"].astype(object)
    out.loc[fee_as_text, "consult_fee"] = out.loc[fee_as_text, "consult_fee"].map(
        lambda v: f"${v:,.2f}")
    return out


def messify_patients(patients: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    out = patients[["patient_id", "dob", "gender", "insurance_type",
                    "registration_date", "distance_km", "sms_opt_in"]].copy()
    out["dob"] = mixed_date_format(out["dob"], rng)
    out["registration_date"] = mixed_date_format(out["registration_date"], rng)

    gender_variants = {"F": ["F", "Female", "female", "f"],
                       "M": ["M", "Male", "male", "m"], "U": ["U", "Unknown", ""]}
    out["gender"] = [v[0] if rng.random() < 0.80 else rng.choice(v[1:])
                     for v in out["gender"].map(gender_variants)]

    ins_alt = {"Self-Pay": ["self pay", "SELF-PAY", "Self Pay"],
               "Commercial": ["commercial", "COMMERCIAL"],
               "Medicare": ["medicare", "MEDICARE"], "Medicaid": ["medicaid", "MEDICAID"]}
    ins = out["insurance_type"].astype(object).copy()
    swap = rng.random(len(ins)) < 0.15
    ins[swap] = [rng.choice(ins_alt[v]) for v in ins[swap]]
    pad = rng.random(len(ins)) < 0.06
    ins[pad] = ins[pad] + " "
    out["insurance_type"] = ins

    out["sms_opt_in"] = np.where(out["sms_opt_in"], "Y", "N")
    missing_dist = rng.random(len(out)) < MISSING_DISTANCE_RATE
    out.loc[missing_dist, "distance_km"] = np.nan

    dup = out.sample(frac=PATIENT_DUPLICATE_RATE, random_state=int(rng.integers(1e9)))
    out = pd.concat([out, dup]).sample(frac=1.0, random_state=int(rng.integers(1e9)))
    return out.reset_index(drop=True), {
        "patient_rows_duplicated": len(dup),
        "patient_distance_nulls": int(missing_dist.sum()),
    }


def messify_appointments(appts: pd.DataFrame,
                         rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    cols = ["appointment_id", "patient_id", "doctor_id", "clinic_id",
            "booking_timestamp", "appointment_date", "slot_start_time",
            "appointment_type", "booking_channel", "sms_reminder_sent", "status"]
    a = appts.copy()
    a["slot_start_time"] = a["slot_start"].dt.strftime("%H:%M")
    twelve_h = rng.random(len(a)) < 0.05
    a.loc[twelve_h, "slot_start_time"] = a.loc[twelve_h, "slot_start"].dt.strftime("%I:%M %p")

    # Logical anomaly: booking recorded after the appointment (historical only).
    hist_idx = a.index[a["status"] != "Scheduled"]
    anomaly_idx = rng.choice(hist_idx, size=int(len(a) * BOOKING_ANOMALY_RATE), replace=False)
    a.loc[anomaly_idx, "booking_timestamp"] = (
        a.loc[anomaly_idx, "appointment_date"]
        + pd.to_timedelta(rng.integers(1, 21, len(anomaly_idx)), unit="D")
        + pd.to_timedelta(rng.integers(8 * 3600, 18 * 3600, len(anomaly_idx)), unit="s"))

    a["booking_timestamp"] = mixed_date_format(a["booking_timestamp"], rng, with_time=True)
    a["appointment_date"] = mixed_date_format(a["appointment_date"], rng)

    # Boolean encodings + nulls for sms_reminder_sent.
    enc = rng.choice(4, size=len(a), p=[0.60, 0.20, 0.15, 0.05])
    sms = a["sms_reminder_sent"].to_numpy()
    encodings = [("Yes", "No"), ("Y", "N"), ("1", "0"), ("TRUE", "FALSE")]
    a["sms_reminder_sent"] = [encodings[e][0] if s else encodings[e][1]
                              for e, s in zip(enc, sms)]
    sms_null = rng.random(len(a)) < MISSING_SMS_RATE
    a.loc[sms_null, "sms_reminder_sent"] = np.nan

    ch_null = rng.random(len(a)) < MISSING_CHANNEL_RATE
    a["booking_channel"] = messy_casing(a["booking_channel"], rng, 0.04, 0.02, 0.03)
    a.loc[ch_null, "booking_channel"] = np.nan

    status_alt = {"No-Show": ["No Show", "no-show", "NOSHOW"],
                  "Completed": ["Complete", "completed"],
                  "Cancelled_Same_Day": ["Cancelled Same Day", "cancelled_same_day"],
                  "Cancelled_Advance": ["Cancelled-Advance", "cancelled_advance"],
                  "Scheduled": ["scheduled", "Booked"]}
    st = messy_casing(a["status"], rng, 0.07, 0.06, 0.05)
    alt = rng.random(len(st)) < 0.02
    st[alt] = [rng.choice(status_alt[v]) for v in a.loc[alt, "status"]]
    a["status"] = st

    a["appointment_type"] = messy_casing(a["appointment_type"], rng, 0.0, 0.0, 0.04)
    bad_doc = rng.random(len(a)) < 0.005
    a.loc[bad_doc, "doctor_id"] = a.loc[bad_doc, "doctor_id"].str.lower() + " "

    a = a[cols]
    # Duplicates: 70% exact re-exports, 30% re-exports with re-cased status.
    dup = a.sample(frac=DUPLICATE_RATE, random_state=int(rng.integers(1e9))).copy()
    recase = rng.random(len(dup)) < 0.30
    dup.loc[recase, "status"] = dup.loc[recase, "status"].str.upper() + " "
    out = pd.concat([a, dup]).sample(frac=1.0, random_state=int(rng.integers(1e9)))

    return out.reset_index(drop=True), {
        "appointment_rows_clean": len(a),
        "appointment_rows_duplicated": len(dup),
        "appointment_booking_after_appt_anomalies": len(anomaly_idx),
        "appointment_sms_reminder_nulls": int(sms_null.sum()),
        "appointment_booking_channel_nulls": int(ch_null.sum()),
        "appointment_status_alt_spellings": int(alt.sum()),
        "appointment_doctor_id_malformed": int(bad_doc.sum()),
        "appointment_slot_time_12h_format": int(twelve_h.sum()),
    }


def messify_billing(bills: pd.DataFrame, appts: pd.DataFrame,
                    rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    b = bills.copy()
    completed_ids = set(appts.loc[appts["status"] == "Completed", "appointment_id"])
    visit_idx = b.index[b["appointment_id"].isin(completed_ids)]
    n_bad = int(len(visit_idx) * BILLING_ANOMALY_RATE)
    bad_idx = rng.choice(visit_idx, size=n_bad, replace=False)
    zero = rng.random(n_bad) < 0.5
    b.loc[bad_idx[zero], "billed_amount"] = 0.0
    b.loc[bad_idx[~zero], "billed_amount"] *= -1

    max_apt = int(appts["appointment_id"].str[3:].astype(int).max())
    orphans = b.sample(n=N_ORPHAN_BILLS, random_state=int(rng.integers(1e9))).copy()
    orphans["appointment_id"] = [f"APT{max_apt + 1000 + i:07d}" for i in range(N_ORPHAN_BILLS)]
    max_bill = int(b["bill_id"].str[1:].astype(int).max())
    orphans["bill_id"] = [f"B{max_bill + 1 + i:07d}" for i in range(N_ORPHAN_BILLS)]

    dups = b.sample(frac=BILL_DUPLICATE_RATE, random_state=int(rng.integers(1e9)))
    b = pd.concat([b, orphans, dups], ignore_index=True)
    b["payment_status"] = messy_casing(b["payment_status"], rng, 0.05, 0.03, 0.04)
    b = b.sample(frac=1.0, random_state=int(rng.integers(1e9))).reset_index(drop=True)
    return b, {
        "billing_nonpositive_amount_on_completed": n_bad,
        "billing_orphan_rows": N_ORPHAN_BILLS,
        "billing_rows_duplicated": len(dups),
    }


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------
def rate_table(df: pd.DataFrame, by: str | pd.Series, name: str) -> pd.DataFrame:
    """No-show rate (share of all scheduled) per group."""
    g = df.groupby(by, observed=True)["is_no_show"].agg(["size", "mean"])
    g.columns = ["appointments", "no_show_rate"]
    g.index.name = name
    g["no_show_rate"] = (g["no_show_rate"] * 100).round(1)
    return g


def generation_summary(appts: pd.DataFrame, doctors: pd.DataFrame,
                       patients: pd.DataFrame, intercept: float) -> dict:
    """Print and return ground-truth statistics of the clean dataset."""
    hist = appts.loc[appts["status"] != "Scheduled"].copy()
    hist["is_no_show"] = hist["status"] == "No-Show"
    slot = hist["slot_start"]
    status_mix = hist["status"].value_counts(normalize=True).mul(100).round(2)
    ns_all = hist["is_no_show"].mean()
    ns_excl_adv = hist.loc[hist["status"] != "Cancelled_Advance", "is_no_show"].mean()
    ns_attended = hist.loc[hist["status"].isin(["Completed", "No-Show"]), "is_no_show"].mean()

    doc_days = hist.groupby(["doctor_id", "appointment_date"]).size().reset_index()
    cap = doc_days["doctor_id"].map(doctors.set_index("doctor_id")["daily_slot_capacity"]).sum()
    utilisation = (hist["status"] == "Completed").sum() / cap

    hist["lead_bucket"] = lead_bucket(hist["lead_days_true"])
    hist["sms"] = np.where(hist["lead_days_true"] == 0, "N/A (same-day)",
                           np.where(hist["sms_reminder_sent"], "Sent", "Not sent"))
    hist["patient_type"] = np.where(hist["is_first_visit"], "First-time", "Returning")
    hist["slot_window"] = np.select(
        [(slot.dt.dayofweek == 0) & (slot.dt.hour < 12),
         (slot.dt.dayofweek == 4) & (slot.dt.hour >= 12)],
        ["Monday AM", "Friday PM"], "All other slots")
    hist["insurance"] = hist["patient_id"].map(patients.set_index("patient_id")["insurance_type"])

    pd.set_option("display.width", 120)
    line = "=" * 72
    print(f"\n{line}\nPHASE 1 - RAW DATA GENERATION SUMMARY (ground truth, pre-messiness)\n{line}")
    print(f"History window      : {DATA_START.date()} -> {SNAPSHOT_DATE.date()} (snapshot)")
    print(f"Forward-booked      : {(appts['status'] == 'Scheduled').sum():,} 'Scheduled' appts "
          f"through {HORIZON_END.date()}")
    print(f"Historical appts    : {len(hist):,}")
    print(f"Calibrated intercept: {intercept:.3f}")
    print("\nStatus mix (historical, %):")
    print(status_mix.to_string())
    print(f"\nNo-show rate - all scheduled           : {ns_all:.1%}")
    print(f"No-show rate - excl. advance cancels   : {ns_excl_adv:.1%}")
    print(f"No-show rate - completed + no-show only: {ns_attended:.1%}")
    print(f"Provider utilisation (completed / capacity on worked days): {utilisation:.1%}")

    tables = {
        "lead_time_bucket": rate_table(hist, "lead_bucket", "lead_time_bucket"),
        "sms_reminder": rate_table(hist, "sms", "sms_reminder"),
        "patient_type": rate_table(hist, "patient_type", "patient_type"),
        "slot_window": rate_table(hist, "slot_window", "slot_window"),
        "specialty": rate_table(hist, "specialty", "specialty").sort_values("no_show_rate"),
        "insurance": rate_table(hist, "insurance", "insurance").sort_values("no_show_rate"),
        "clinic": rate_table(hist, "clinic_id", "clinic_id"),
    }
    for title, tbl in tables.items():
        print(f"\nNo-show rate by {title}:\n{tbl.to_string()}")

    return {
        "historical_appointments": int(len(hist)),
        "scheduled_future_appointments": int((appts["status"] == "Scheduled").sum()),
        "calibrated_intercept": round(intercept, 4),
        "status_mix_pct": status_mix.to_dict(),
        "no_show_rate_all_scheduled": round(float(ns_all), 4),
        "no_show_rate_excl_advance_cancel": round(float(ns_excl_adv), 4),
        "no_show_rate_completed_plus_noshow": round(float(ns_attended), 4),
        "provider_utilisation": round(float(utilisation), 4),
        "signal_tables": {k: v.reset_index().to_dict(orient="records")
                          for k, v in tables.items()},
    }


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_RAW_DIR)
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    args = parse_args()
    rng = np.random.default_rng(args.seed)
    Faker.seed(args.seed)
    fake = Faker("en_US")
    args.out_dir.mkdir(parents=True, exist_ok=True)

    log.info("Building dimensions (seed=%d)", args.seed)
    clinics = build_clinics()
    doctors = build_doctors(rng, fake)
    patients = build_patients(rng)

    log.info("Simulating appointments")
    appts, intercept = build_appointments(doctors, clinics, patients, rng)
    patients = finalize_registration_dates(patients, appts, rng)

    log.info("Generating billing")
    bills, n_unbilled = build_billing(appts, doctors, patients, rng)

    summary = generation_summary(appts, doctors, patients, intercept)

    log.info("Injecting real-world messiness")
    raw_clinics = messify_clinics(clinics)
    raw_doctors = messify_doctors(doctors, rng)
    raw_patients, m_pat = messify_patients(patients, rng)
    raw_appts, m_apt = messify_appointments(appts, rng)
    raw_bills, m_bill = messify_billing(bills, appts, rng)

    outputs = {
        "raw_clinics.csv": raw_clinics, "raw_doctors.csv": raw_doctors,
        "raw_patients.csv": raw_patients, "raw_appointments.csv": raw_appts,
        "raw_billing.csv": raw_bills,
    }
    for fname, df in outputs.items():
        df.to_csv(args.out_dir / fname, index=False)
        log.info("Wrote %-22s %8s rows x %2d cols", fname, f"{len(df):,}", df.shape[1])

    manifest = {
        "seed": args.seed,
        "data_start": str(DATA_START.date()),
        "snapshot_date": str(SNAPSHOT_DATE.date()),
        "horizon_end": str(HORIZON_END.date()),
        "new_patient_rule": ("first appointment in data AND registration_date "
                             "within 120 days before the appointment"),
        "row_counts": {k: len(v) for k, v in outputs.items()},
        "injected_issues": {**m_pat, **m_apt, **m_bill,
                            "completed_visits_unbilled": n_unbilled},
        "ground_truth": summary,
    }
    with open(args.out_dir / "_generation_manifest.json", "w") as fh:
        json.dump(manifest, fh, indent=2, default=str)

    print(f"\n{'=' * 72}\nINJECTED DATA-QUALITY ISSUES (for ETL reconciliation)\n{'=' * 72}")
    for k, v in manifest["injected_issues"].items():
        print(f"  {k:<45} {v:>8,}")
    print(f"\nRaw files written to: {args.out_dir}")


if __name__ == "__main__":
    main()
