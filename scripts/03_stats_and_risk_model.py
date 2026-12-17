#!/usr/bin/env python3
"""
03_stats_and_risk_model.py
==========================

Phase 4 - Statistical validation, leakage-free no-show risk scoring,
          business-impact simulation, and BI export generation.

Workflow
--------
1. Pull enriched appointment data from ``data/processed/clinic_ops.db`` via
   the leakage-free ``vw_patient_appointment_history`` view + dimensions.
2. Statistical hypothesis tests (``scipy.stats``):
   * Chi-Square tests of independence + Cramer's V across key operational
     drivers (SMS reminder, lead-time bucket, insurance type, specialty,
     prior no-show cohort, Monday-AM/Friday-PM window, channel, new patient).
   * Non-parametric Mann-Whitney U test (+ rank-biserial effect size)
     comparing booking lead days between No-Show and Completed visits.
3. Leakage-free Logistic Regression baseline (``scikit-learn``):
   * Strict chronological train/test split (first 14 months train, final
     4 historical months out-of-time test) using ONLY pre-appointment features.
   * Calibrated probabilities (``no_show_risk_score``), ROC-AUC, PR-AUC,
     Brier score, cost-optimized decision threshold, odds-ratio drivers, and
     Low / Medium / High risk tiering applied to upcoming ``Scheduled`` slots.
4. Business Impact & ROI Scenario Simulation:
   * Quantifies monthly & annual recovered revenue under conservative 20%,
     base 25%, and stretch 30% no-show reduction in targeted segments via
     two-way SMS/WhatsApp reminders + controlled High-Risk slot overbooking.
5. Exports PII-free, BI-ready CSVs to ``data/exports/`` for Tableau / Power BI
   plus ``data/processed/phase4_stats_and_model_report.json``.

Usage
-----
    python scripts/03_stats_and_risk_model.py
"""
from __future__ import annotations

import json
import logging
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    confusion_matrix,
    fbeta_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

# ---------------------------------------------------------------------------
# Configuration & business economics
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DB_PATH = PROJECT_ROOT / "data" / "processed" / "clinic_ops.db"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
EXPORTS_DIR = PROJECT_ROOT / "data" / "exports"

TRAIN_CUTOFF_DATE = "2026-07-31"         # 14m train (2025-06..2026-07), 4m OOT test (2026-08..2026-11)
RANDOM_STATE = 42

# Operational economics for threshold optimization & ROI simulation
OUTREACH_COST_DIGITAL = 0.35             # USD per two-way WhatsApp/SMS reminder sequence
OUTREACH_COST_PHONE = 2.75               # USD per live coordinator call (High-Risk / no SMS opt-in)
OVERBOOK_OVERTIME_COST = 55.00           # USD provider/staff overtime penalty when double-booked slot collides
EXPECTED_REDUCTION_FOR_THRESHOLD = 0.25  # 25% base-case relative no-show reduction on intervened slots
LOW_RISK_MAX = 0.15                      # <15% predicted probability -> Low Risk

NUMERIC_FEATURES = [
    "log1p_lead_days",
    "is_same_day",
    "is_new_patient",
    "prior_resolved_appts",
    "prior_no_show_count",
    "prior_no_show_rate",
    "prev_was_no_show",
    "prior_sameday_cancel_count",
    "patient_age_at_appt",
    "log1p_distance_km",
    "sms_opt_in",
    "is_monday_am",
    "is_friday_pm",
]

CATEGORICAL_FEATURES = [
    "lead_time_bucket",
    "sms_reminder_status",
    "booking_channel",
    "appointment_type",
    "specialty",
    "clinic_id",
    "insurance_type",
    "day_of_week",
    "time_of_day_bucket",
]

log = logging.getLogger("stats_and_risk")


# ---------------------------------------------------------------------------
# Data loading & pre-visit feature preparation
# ---------------------------------------------------------------------------
def load_modeling_frame(con: sqlite3.Connection) -> pd.DataFrame:
    """Load enriched appointments joined with dimensions (strictly PII-free)."""
    query = """
    SELECT
        v.appointment_key,
        v.appointment_id,
        v.patient_key,
        v.patient_hash,
        dd.full_date                AS appointment_date,
        dd.year_month,
        dd.month                    AS appointment_month,
        v.appointment_datetime,
        v.booking_timestamp,
        dc.clinic_id,
        dc.clinic_name,
        doc.doctor_id,
        doc.doctor_name,
        doc.specialty,
        doc.cost_per_slot,
        v.consult_fee,
        v.insurance_type,
        v.gender,
        v.distance_km,
        v.distance_band,
        v.sms_opt_in,
        v.appointment_type,
        v.booking_channel,
        v.sms_reminder_status,
        v.booking_lead_days,
        v.lead_time_bucket,
        v.lead_time_bucket_order,
        v.day_of_week,
        v.day_of_week_num,
        v.slot_hour,
        v.time_of_day_bucket,
        v.patient_age_at_appt,
        v.age_group_at_appt,
        v.is_new_patient,
        v.patient_appt_seq,
        v.prior_resolved_appts,
        v.prior_no_show_count,
        v.prior_completed_count,
        v.prior_sameday_cancel_count,
        v.prior_no_show_rate,
        v.prev_was_no_show,
        v.prior_noshow_cohort,
        v.status,
        v.is_completed,
        v.is_no_show,
        v.is_cancelled_same_day,
        v.is_cancelled_advance,
        v.is_scheduled,
        v.lost_revenue
    FROM vw_patient_appointment_history v
    JOIN dim_date dd     ON dd.date_key    = v.appointment_date_key
    JOIN dim_clinics dc  ON dc.clinic_key  = v.clinic_key
    JOIN dim_doctors doc ON doc.doctor_key = v.doctor_key
    ORDER BY v.appointment_datetime, v.appointment_key;
    """
    df = pd.read_sql_query(query, con)
    df["log1p_lead_days"] = np.log1p(df["booking_lead_days"])
    df["log1p_distance_km"] = np.log1p(df["distance_km"])
    df["is_same_day"] = (df["booking_lead_days"] == 0).astype(int)
    df["is_monday_am"] = ((df["day_of_week_num"] == 0) & (df["slot_hour"] < 12)).astype(int)
    df["is_friday_pm"] = ((df["day_of_week_num"] == 4) & (df["slot_hour"] >= 12)).astype(int)
    df["slot_window"] = np.select(
        [df["is_monday_am"] == 1, df["is_friday_pm"] == 1],
        ["Monday AM", "Friday PM"],
        "Other Slots",
    )
    return df


# ---------------------------------------------------------------------------
# 1 & 2. Statistical hypothesis tests
# ---------------------------------------------------------------------------
def cramers_v(table: np.ndarray) -> tuple[float, int, float, float]:
    """Return chi2, dof, p_value, and bias-uncorrected Cramer's V."""
    chi2, p_val, dof, _ = stats.chi2_contingency(table, correction=False)
    n = table.sum()
    min_dim = min(table.shape[0] - 1, table.shape[1] - 1)
    v = float(np.sqrt(chi2 / (n * max(min_dim, 1))))
    return float(chi2), int(dof), float(p_val), v


def effect_label(v: float, dof_min: int = 1) -> str:
    """Cohen (1988) benchmarks for Cramer's V (df* = 1)."""
    if v < 0.05:
        return "Negligible"
    if v < 0.10:
        return "Small"
    if v < 0.25:
        return "Moderate"
    return "Strong"


def run_chi_square_suite(hist: pd.DataFrame) -> pd.DataFrame:
    """Run Chi-Square independence tests across operational hypotheses."""
    specs = [
        (
            "Lead-Time Bucket vs. No-Show (all historical)",
            hist,
            "lead_time_bucket",
        ),
        (
            "SMS Reminder (Sent vs. Not Sent, lead >= 1d)",
            hist.loc[(hist["booking_lead_days"] >= 1)
                     & hist["sms_reminder_status"].isin(["Sent", "Not Sent"])],
            "sms_reminder_status",
        ),
        (
            "Booking Channel vs. No-Show (known channel)",
            hist.loc[hist["booking_channel"] != "Unknown"],
            "booking_channel",
        ),
        (
            "Insurance Type vs. No-Show",
            hist,
            "insurance_type",
        ),
        (
            "Prior No-Show Cohort (point-in-time) vs. No-Show",
            hist,
            "prior_noshow_cohort",
        ),
        (
            "Slot Window (Mon AM / Fri PM / Other) vs. No-Show",
            hist,
            "slot_window",
        ),
        (
            "Specialty vs. No-Show",
            hist,
            "specialty",
        ),
        (
            "New vs. Returning Patient vs. No-Show",
            hist,
            "is_new_patient",
        ),
    ]
    rows = []
    for label, sub, col in specs:
        ct = pd.crosstab(sub[col], sub["is_no_show"])
        chi2, dof, p_val, v = cramers_v(ct.to_numpy())
        rates = (ct[1] / ct.sum(axis=1) * 100).round(2)
        rows.append({
            "hypothesis_test": label,
            "feature": col,
            "n": int(len(sub)),
            "chi2": round(chi2, 2),
            "dof": dof,
            "p_value": p_val,
            "p_value_display": "< 1e-16" if p_val < 1e-16 else f"{p_val:.3e}",
            "cramers_v": round(v, 4),
            "effect_size_tier": effect_label(v),
            "min_group_noshow_pct": float(rates.min()),
            "max_group_noshow_pct": float(rates.max()),
            "spread_pp": round(float(rates.max() - rates.min()), 2),
        })
    return pd.DataFrame(rows).sort_values("cramers_v", ascending=False).reset_index(drop=True)


def run_mann_whitney_lead_time(hist: pd.DataFrame) -> dict:
    """Compare booking_lead_days for No-Show vs. Completed visits."""
    ns = hist.loc[hist["status"] == "No-Show", "booking_lead_days"].to_numpy()
    comp = hist.loc[hist["status"] == "Completed", "booking_lead_days"].to_numpy()

    u_stat, p_val = stats.mannwhitneyu(ns, comp, alternative="two-sided")
    n1, n2 = len(ns), len(comp)
    # Common-language effect size P(X_noshow > X_completed) + 0.5*P(tie)
    cles = float(u_stat / (n1 * n2))
    # Rank-biserial correlation r_rb = 2 * CLES - 1 (positive => No-Show has longer lead time)
    rank_biserial = float(2.0 * cles - 1.0)
    skew_all = float(stats.skew(np.concatenate([ns, comp])))

    return {
        "n_no_show": int(n1),
        "n_completed": int(n2),
        "no_show_median_days": float(np.median(ns)),
        "no_show_iqr_days": [float(np.percentile(ns, 25)), float(np.percentile(ns, 75))],
        "no_show_mean_days": round(float(np.mean(ns)), 2),
        "completed_median_days": float(np.median(comp)),
        "completed_iqr_days": [float(np.percentile(comp, 25)), float(np.percentile(comp, 75))],
        "completed_mean_days": round(float(np.mean(comp)), 2),
        "lead_time_skewness": round(skew_all, 3),
        "mann_whitney_u": float(u_stat),
        "p_value": float(p_val),
        "p_value_display": "< 1e-16" if p_val < 1e-16 else f"{p_val:.3e}",
        "common_language_effect_size": round(cles, 4),
        "rank_biserial_r": round(rank_biserial, 4),
    }


# ---------------------------------------------------------------------------
# 3. Leakage-free Logistic Regression risk model
# ---------------------------------------------------------------------------
def build_risk_pipeline() -> Pipeline:
    """Pre-appointment preprocessor + calibrated L2 Logistic Regression."""
    pre = ColumnTransformer(
        transformers=[
            ("num", StandardScaler(), NUMERIC_FEATURES),
            (
                "cat",
                OneHotEncoder(drop="first", handle_unknown="ignore", sparse_output=False),
                CATEGORICAL_FEATURES,
            ),
        ],
        remainder="drop",
    )
    clf = LogisticRegression(C=1.0, max_iter=1000, random_state=RANDOM_STATE)
    return Pipeline([("prep", pre), ("clf", clf)])


def select_business_threshold(y_true: np.ndarray, probs: np.ndarray,
                              fees: np.ndarray, opt_in: np.ndarray) -> tuple[float, pd.DataFrame]:
    """
    Choose the probability cutoff tau* that maximizes expected net monthly value
    of targeted pre-visit outreach on the training cohort.

    Expected net value of flagging slot i:
        If y_i == 1 (true no-show): expected recovered revenue = r * fee_i - c_i
        If y_i == 0 (would attend): outreach cost = -c_i
    In closed form, tau_theoretical ~ c / (r * E[fee]), which we verify empirically
    over a threshold grid while also guarding recall/precision balance.
    """
    unit_cost = np.where(opt_in == 1, OUTREACH_COST_DIGITAL + 0.35 * OUTREACH_COST_PHONE,
                         OUTREACH_COST_PHONE)
    grid = np.round(np.arange(0.10, 0.46, 0.01), 2)
    records = []
    for tau in grid:
        pred = (probs >= tau).astype(int)
        flagged = pred == 1
        net_val = np.sum(
            flagged * (y_true * EXPECTED_REDUCTION_FOR_THRESHOLD * fees - unit_cost)
        )
        # Operational capacity guardrail: high-risk tier should target top 20%-38% of active roster
        records.append({
            "threshold": float(tau),
            "flagged_share": round(float(flagged.mean()), 4),
            "precision": round(float(precision_score(y_true, pred, zero_division=0)), 4),
            "recall": round(float(recall_score(y_true, pred, zero_division=0)), 4),
            "f2_score": round(float(fbeta_score(y_true, pred, beta=2, zero_division=0)), 4),
            "net_expected_value": round(float(net_val), 2),
        })
    curve = pd.DataFrame(records)
    # Select threshold maximizing F2-weighted operational efficiency inside actionable capacity (<= 35% of roster)
    feasible = curve.loc[(curve["flagged_share"] >= 0.18) & (curve["flagged_share"] <= 0.35)]
    best_row = feasible.sort_values(["f2_score", "net_expected_value"], ascending=False).iloc[0]
    return float(best_row["threshold"]), curve


def extract_odds_ratios(pipe: Pipeline) -> pd.DataFrame:
    """Extract standardized/one-hot coefficients and odds ratios."""
    prep: ColumnTransformer = pipe.named_steps["prep"]
    clf: LogisticRegression = pipe.named_steps["clf"]
    names = [n.replace("num__", "").replace("cat__", "") for n in prep.get_feature_names_out()]
    coefs = clf.coef_[0]
    out = pd.DataFrame({
        "feature": names,
        "log_odds_coef": np.round(coefs, 4),
        "odds_ratio": np.round(np.exp(coefs), 4),
    })
    return out.sort_values("log_odds_coef", ascending=False).reset_index(drop=True)


def assign_risk_tier(scores: pd.Series | np.ndarray, high_cutoff: float) -> pd.Series:
    """Assign Low / Medium / High risk tiers from calibrated probabilities."""
    s = pd.Series(scores)
    return pd.Series(
        np.select(
            [s >= high_cutoff, s >= LOW_RISK_MAX],
            ["High Risk", "Medium Risk"],
            "Low Risk",
        ),
        index=s.index,
    )


def train_and_evaluate_model(df: pd.DataFrame) -> tuple[Pipeline, dict, pd.DataFrame, pd.DataFrame]:
    """
    Train on active historical appointments (excluding advance cancellations,
    which are already off the roster before the T-48h reminder/overbook run).
    """
    active_hist = df.loc[(df["is_scheduled"] == 0) & (df["is_cancelled_advance"] == 0)].copy()
    train = active_hist.loc[active_hist["appointment_date"] <= TRAIN_CUTOFF_DATE].copy()
    test = active_hist.loc[active_hist["appointment_date"] > TRAIN_CUTOFF_DATE].copy()

    feature_cols = NUMERIC_FEATURES + CATEGORICAL_FEATURES
    pipe = build_risk_pipeline()
    pipe.fit(train[feature_cols], train["is_no_show"])

    train_probs = pipe.predict_proba(train[feature_cols])[:, 1]
    test_probs = pipe.predict_proba(test[feature_cols])[:, 1]

    high_tau, tau_curve = select_business_threshold(
        train["is_no_show"].to_numpy(),
        train_probs,
        train["consult_fee"].to_numpy(),
        train["sms_opt_in"].to_numpy(),
    )

    test_pred = (test_probs >= high_tau).astype(int)
    y_test = test["is_no_show"].to_numpy()
    tn, fp, fn, tp = confusion_matrix(y_test, test_pred).ravel()
    base_rate = float(y_test.mean())
    prec = float(precision_score(y_test, test_pred))
    rec = float(recall_score(y_test, test_pred))

    test["no_show_risk_score"] = np.round(test_probs, 4)
    test["risk_tier"] = assign_risk_tier(test_probs, high_tau).to_numpy()

    tier_eval = (
        test.groupby("risk_tier", observed=True)
        .agg(
            appointments=("appointment_key", "count"),
            actual_no_shows=("is_no_show", "sum"),
            mean_predicted_prob=("no_show_risk_score", "mean"),
            actual_no_show_rate=("is_no_show", "mean"),
            slot_lost_revenue=("lost_revenue", "sum"),
        )
        .reindex(["High Risk", "Medium Risk", "Low Risk"])
    )
    tier_eval["share_of_appts_pct"] = (tier_eval["appointments"] / len(test) * 100).round(2)
    tier_eval["share_of_noshows_pct"] = (
        tier_eval["actual_no_shows"] / tier_eval["actual_no_shows"].sum() * 100
    ).round(2)
    tier_eval["mean_predicted_prob_pct"] = (tier_eval["mean_predicted_prob"] * 100).round(2)
    tier_eval["actual_no_show_rate_pct"] = (tier_eval["actual_no_show_rate"] * 100).round(2)

    odds_df = extract_odds_ratios(pipe)

    metrics = {
        "modeling_population": "Active schedule at T-48h (excludes advance cancellations)",
        "train_period": f"2025-06-01 to {TRAIN_CUTOFF_DATE}",
        "test_period": "2026-08-01 to 2026-11-30 (4-month out-of-time holdout)",
        "train_rows": int(len(train)),
        "test_rows": int(len(test)),
        "train_base_noshow_rate": round(float(train["is_no_show"].mean()), 4),
        "test_base_noshow_rate": round(base_rate, 4),
        "train_roc_auc": round(float(roc_auc_score(train["is_no_show"], train_probs)), 4),
        "test_roc_auc": round(float(roc_auc_score(y_test, test_probs)), 4),
        "test_pr_auc": round(float(average_precision_score(y_test, test_probs)), 4),
        "test_brier_score": round(float(brier_score_loss(y_test, test_probs)), 4),
        "test_mean_predicted_prob": round(float(test_probs.mean()), 4),
        "high_risk_threshold": high_tau,
        "low_risk_threshold": LOW_RISK_MAX,
        "at_threshold": {
            "flagged_appointments": int(test_pred.sum()),
            "flagged_share_pct": round(float(test_pred.mean() * 100), 2),
            "precision": round(prec, 4),
            "recall": round(rec, 4),
            "specificity": round(float(tn / (tn + fp)), 4),
            "f1_score": round(float(2 * prec * rec / max(prec + rec, 1e-9)), 4),
            "f2_score": round(float(fbeta_score(y_test, test_pred, beta=2)), 4),
            "lift_over_base_rate": round(float(prec / base_rate), 2),
            "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        },
        "oot_tier_calibration": tier_eval[
            [
                "appointments",
                "share_of_appts_pct",
                "actual_no_shows",
                "share_of_noshows_pct",
                "mean_predicted_prob_pct",
                "actual_no_show_rate_pct",
                "slot_lost_revenue",
            ]
        ]
        .reset_index()
        .to_dict(orient="records"),
        "top_positive_odds_ratios": odds_df.head(8).to_dict(orient="records"),
        "top_protective_odds_ratios": odds_df.tail(6).sort_values("odds_ratio").to_dict(orient="records"),
        "threshold_grid_preview": tau_curve.to_dict(orient="records"),
    }
    return pipe, metrics, test, odds_df


# ---------------------------------------------------------------------------
# Score upcoming 'Scheduled' appointments & assign actions
# ---------------------------------------------------------------------------
def score_upcoming_appointments(df: pd.DataFrame, pipe: Pipeline,
                                high_tau: float) -> pd.DataFrame:
    """Score forward-booked Scheduled appointments into actionable worklists."""
    upcoming = df.loc[df["is_scheduled"] == 1].copy()
    feature_cols = NUMERIC_FEATURES + CATEGORICAL_FEATURES
    probs = pipe.predict_proba(upcoming[feature_cols])[:, 1]
    upcoming["no_show_risk_score"] = np.round(probs, 4)
    upcoming["risk_tier"] = assign_risk_tier(probs, high_tau).to_numpy()
    upcoming["expected_revenue_at_risk"] = (upcoming["no_show_risk_score"]
                                            * upcoming["consult_fee"]).round(2)

    # Count High-Risk slots per doctor-day to determine controlled overbooking eligibility
    hr_per_doc_day = (
        upcoming.assign(_hr=(upcoming["risk_tier"] == "High Risk").astype(int))
        .groupby(["doctor_id", "appointment_date"])["_hr"]
        .transform("sum")
    )
    upcoming["overbook_buffer_eligible"] = (
        (upcoming["risk_tier"] == "High Risk") & (hr_per_doc_day >= 3)
    ).astype(int)

    upcoming["recommended_action"] = np.select(
        [
            (upcoming["risk_tier"] == "High Risk") & (upcoming["overbook_buffer_eligible"] == 1),
            (upcoming["risk_tier"] == "High Risk") & (upcoming["sms_opt_in"] == 0),
            upcoming["risk_tier"] == "High Risk",
            upcoming["risk_tier"] == "Medium Risk",
        ],
        [
            "48h Two-Way WhatsApp + Coordinator Call + Session Overbook Buffer (1 slot)",
            "48h Live Coordinator Confirmation Call + Waitlist Standby",
            "48h Two-Way WhatsApp/SMS Confirmation + Auto-Waitlist Backfill",
            "48h + 24h Two-Way SMS/WhatsApp Reminder with 1-Tap Reschedule",
        ],
        "Standard 24h Automated SMS Reminder",
    )
    return upcoming.sort_values("expected_revenue_at_risk", ascending=False).reset_index(drop=True)


# ---------------------------------------------------------------------------
# 4. Business impact & ROI scenario simulation
# ---------------------------------------------------------------------------
def simulate_business_impact(test: pd.DataFrame, con: sqlite3.Connection) -> tuple[pd.DataFrame, dict]:
    """
    Simulate monthly revenue recovery on the 4-month out-of-time holdout
    (scaled per calendar month) across Conservative (20%), Base (25%), and
    Stretch (30%) no-show reduction assumptions in targeted segments.

    Two operational levers on High-Risk (+ unreminded Medium-Risk) slots:
      1. Targeted Two-Way SMS/WhatsApp + Coordinator Call Outreach:
         Reduces no-shows in the targeted cohort by r in {20%, 25%, 30%}.
      2. Controlled Overbooking Buffer on High-Risk Provider Sessions:
         Adds at most 1 standby/overbook slot on doctor-days with >= 3
         remaining High-Risk appointments. Expected filled value accounts
         for residual no-show probability after outreach and deducts
         $55 provider overtime whenever 0 no-shows occur in that session.
    """
    n_test_months = test["year_month"].nunique()
    exec_kpis = pd.read_sql_query("SELECT * FROM vw_executive_monthly_kpis", con)
    baseline_monthly_noshow_loss = float(exec_kpis["noshow_lost_revenue"].mean())
    baseline_monthly_net_leakage = float(exec_kpis["net_revenue_leakage"].mean())
    baseline_monthly_unbilled = float(exec_kpis["unbilled_visit_leakage"].mean())
    baseline_monthly_capacity = float(exec_kpis["available_slot_capacity"].mean())
    baseline_utilization_pct = float(
        100.0 * exec_kpis["completed_visits"].sum() / exec_kpis["available_slot_capacity"].sum()
    )

    # Target cohort: all High-Risk slots + Medium-Risk slots missing an SMS reminder
    targeted = test.loc[
        (test["risk_tier"] == "High Risk")
        | ((test["risk_tier"] == "Medium Risk") & (test["sms_reminder_status"] != "Sent"))
    ].copy()

    n_targeted_monthly = len(targeted) / n_test_months
    targeted_noshow_appts_monthly = float(targeted["is_no_show"].sum()) / n_test_months
    targeted_noshow_rev_monthly = float(
        targeted.loc[targeted["is_no_show"] == 1, "consult_fee"].sum()
    ) / n_test_months

    # Outreach cost per month across ALL targeted appointments (not just true no-shows!)
    is_high = targeted["risk_tier"] == "High Risk"
    has_sms = targeted["sms_opt_in"] == 1
    per_slot_cost = np.select(
        [is_high & ~has_sms, is_high & has_sms],
        [OUTREACH_COST_PHONE, OUTREACH_COST_DIGITAL + 0.40 * OUTREACH_COST_PHONE],
        OUTREACH_COST_DIGITAL,
    )
    monthly_outreach_cost = float(per_slot_cost.sum()) / n_test_months

    # Controlled overbooking sessions: doctor-days in OOT test with >= 3 High-Risk slots
    hr_sessions = (
        test.loc[test["risk_tier"] == "High Risk"]
        .groupby(["doctor_id", "appointment_date"])
        .agg(
            hr_slots=("appointment_key", "count"),
            mean_prob=("no_show_risk_score", "mean"),
            consult_fee=("consult_fee", "first"),
        )
    )
    qualifying_sessions = hr_sessions.loc[hr_sessions["hr_slots"] >= 3].copy()
    monthly_overbook_sessions = len(qualifying_sessions) / n_test_months

    scenarios = [
        ("Conservative (20% Reduction)", 0.20, 0.70),
        ("Base Case (25% Reduction)", 0.25, 0.75),
        ("Stretch (30% Reduction)", 0.30, 0.80),
    ]
    rows = []
    for name, red_rate, buffer_fill_rate in scenarios:
        # Lever 1: Outreach-driven prevented no-shows
        prevented_noshows_mo = targeted_noshow_appts_monthly * red_rate
        outreach_gross_rev_mo = targeted_noshow_rev_monthly * red_rate

        # Lever 2: Controlled 1-slot overbook buffer on qualifying doctor-days
        # Residual no-show probability per High-Risk slot after outreach reduction
        p_res = (qualifying_sessions["mean_prob"] * (1.0 - red_rate)).clip(0.01, 0.95)
        k = qualifying_sessions["hr_slots"]
        # P(at least 1 residual no-show absorbs the buffer slot without overtime)
        p_at_least_one_open = 1.0 - np.power(1.0 - p_res, k)
        p_collision = 1.0 - p_at_least_one_open
        # Buffer patient themselves attends at (1 - clinic average same-day/short-lead rate ~0.92)
        attend_factor = 0.92 * buffer_fill_rate
        overbook_gross_mo = float(
            (attend_factor * p_at_least_one_open * qualifying_sessions["consult_fee"]).sum()
        ) / n_test_months
        overbook_overtime_mo = float(
            (attend_factor * p_collision * OVERBOOK_OVERTIME_COST).sum()
        ) / n_test_months
        overbook_slots_filled_mo = float((attend_factor * p_at_least_one_open).sum()) / n_test_months

        gross_recovered_mo = outreach_gross_rev_mo + overbook_gross_mo
        total_program_cost_mo = monthly_outreach_cost + overbook_overtime_mo
        net_recovered_mo = gross_recovered_mo - total_program_cost_mo
        util_lift_pp = 100.0 * (prevented_noshows_mo + overbook_slots_filled_mo) / baseline_monthly_capacity

        rows.append({
            "scenario": name,
            "assumed_noshow_reduction_pct": round(red_rate * 100, 0),
            "targeted_appts_per_month": round(n_targeted_monthly, 1),
            "overbooked_sessions_per_month": round(monthly_overbook_sessions, 1),
            "recovered_visits_per_month": round(prevented_noshows_mo + overbook_slots_filled_mo, 1),
            "outreach_recovered_rev_monthly": round(outreach_gross_rev_mo, 2),
            "overbook_recovered_rev_monthly": round(overbook_gross_mo, 2),
            "gross_recovered_rev_monthly": round(gross_recovered_mo, 2),
            "program_cost_monthly": round(total_program_cost_mo, 2),
            "net_recovered_rev_monthly": round(net_recovered_mo, 2),
            "net_recovered_rev_annual": round(net_recovered_mo * 12, 2),
            "pct_of_noshow_leakage_recovered": round(100.0 * net_recovered_mo / baseline_monthly_noshow_loss, 2),
            "projected_utilization_lift_pp": round(util_lift_pp, 2),
            "projected_utilization_pct": round(baseline_utilization_pct + util_lift_pp, 2),
            "roi_multiple": round(net_recovered_mo / max(total_program_cost_mo, 1.0), 1),
        })

    sim_df = pd.DataFrame(rows)
    context = {
        "baseline_monthly_noshow_lost_revenue": round(baseline_monthly_noshow_loss, 2),
        "baseline_monthly_net_revenue_leakage": round(baseline_monthly_net_leakage, 2),
        "baseline_monthly_unbilled_visit_leakage": round(baseline_monthly_unbilled, 2),
        "baseline_provider_utilization_pct": round(baseline_utilization_pct, 2),
        "targeted_share_of_oot_noshows_pct": round(
            float(targeted["is_no_show"].sum() / test["is_no_show"].sum() * 100), 2
        ),
        "monthly_outreach_cost": round(monthly_outreach_cost, 2),
    }
    return sim_df, context


# ---------------------------------------------------------------------------
# 5. BI-ready CSV exports (Tableau Public / Power BI)
# ---------------------------------------------------------------------------
def export_bi_tables(con: sqlite3.Connection, upcoming: pd.DataFrame,
                     chi_df: pd.DataFrame, sim_df: pd.DataFrame) -> dict[str, int]:
    """Write clean, denormalized, PII-free BI tables to data/exports/."""
    EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    def _save(name: str, frame: pd.DataFrame) -> None:
        frame.to_csv(EXPORTS_DIR / name, index=False)
        counts[name] = len(frame)
        log.info("Exported %-44s %7s rows", name, f"{len(frame):,}")

    # 1. Executive Monthly KPIs (Page 1 KPI cards, MoM deltas, leakage waterfall/trend)
    _save(
        "bi_executive_monthly_kpis.csv",
        pd.read_sql_query("SELECT * FROM vw_executive_monthly_kpis ORDER BY year_month", con),
    )

    # 2. Clinic x Specialty Monthly (Page 1 Clinic Utilization vs No-Show + Specialty bar)
    _save(
        "bi_clinic_specialty_monthly.csv",
        pd.read_sql_query(
            "SELECT * FROM vw_specialty_clinic_monthly ORDER BY year_month, clinic_id, specialty",
            con,
        ),
    )

    # 3. Doctor Benchmark Scorecard
    doctor_sql = """
    WITH doc_appts AS (
        SELECT
            fa.doctor_key,
            COUNT(*)                                                    AS total_scheduled,
            SUM(fa.is_completed)                                        AS completed_visits,
            SUM(fa.is_no_show)                                          AS no_show_visits,
            SUM(fa.is_cancelled_same_day)                               AS same_day_cancels,
            ROUND(SUM(fa.lost_revenue), 2)                              AS slot_revenue_leakage,
            ROUND(SUM(CASE
                WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
                THEN fa.consult_fee ELSE 0
            END), 2)                                                    AS unbilled_visit_leakage
        FROM fact_appointments fa
        WHERE fa.is_scheduled = 0
        GROUP BY fa.doctor_key
    ),
    doc_cap AS (
        SELECT fpc.doctor_key, SUM(fpc.available_slots) AS available_slot_capacity
        FROM fact_provider_capacity fpc
        JOIN dim_date dd ON dd.date_key = fpc.date_key
        WHERE dd.is_history = 1
        GROUP BY fpc.doctor_key
    )
    SELECT
        doc.doctor_id,
        doc.doctor_name,
        dc.clinic_id,
        dc.clinic_name,
        doc.specialty,
        doc.consult_fee,
        doc.daily_slot_capacity,
        doc.working_days,
        da.total_scheduled,
        da.completed_visits,
        da.no_show_visits,
        da.same_day_cancels,
        dcap.available_slot_capacity,
        ROUND(100.0 * da.completed_visits / NULLIF(dcap.available_slot_capacity, 0), 2) AS provider_utilization_pct,
        ROUND(100.0 * da.no_show_visits / NULLIF(da.total_scheduled, 0), 2)             AS no_show_rate_pct,
        da.slot_revenue_leakage,
        da.unbilled_visit_leakage,
        ROUND(da.slot_revenue_leakage + da.unbilled_visit_leakage, 2)                   AS gross_revenue_leakage
    FROM doc_appts da
    JOIN dim_doctors doc ON doc.doctor_key = da.doctor_key
    JOIN dim_clinics dc  ON dc.clinic_key  = doc.clinic_key
    JOIN doc_cap dcap    ON dcap.doctor_key = da.doctor_key
    ORDER BY doc.specialty, provider_utilization_pct DESC;
    """
    _save("bi_doctor_scorecard.csv", pd.read_sql_query(doctor_sql, con))

    # 4. Lead-Time x SMS Reminder x Channel x Clinic x Specialty Cube (Page 2 Heatmap #1)
    lead_sms_sql = """
    SELECT
        dc.clinic_id,
        dc.clinic_name,
        doc.specialty,
        fa.lead_time_bucket_order,
        fa.lead_time_bucket,
        fa.sms_reminder_status,
        fa.booking_channel,
        dp.insurance_type,
        COUNT(*)                           AS scheduled_appointments,
        SUM(fa.is_completed)               AS completed_visits,
        SUM(fa.is_no_show)                 AS no_show_visits,
        SUM(fa.is_cancelled_same_day)      AS same_day_cancels,
        ROUND(SUM(fa.lost_revenue), 2)     AS slot_revenue_leakage
    FROM fact_appointments fa
    JOIN dim_clinics dc  ON dc.clinic_key  = fa.clinic_key
    JOIN dim_doctors doc ON doc.doctor_key = fa.doctor_key
    JOIN dim_patients dp ON dp.patient_key = fa.patient_key
    WHERE fa.is_scheduled = 0
    GROUP BY
        dc.clinic_id, dc.clinic_name, doc.specialty,
        fa.lead_time_bucket_order, fa.lead_time_bucket,
        fa.sms_reminder_status, fa.booking_channel, dp.insurance_type
    ORDER BY fa.lead_time_bucket_order, dc.clinic_id, doc.specialty;
    """
    _save("bi_leadtime_sms_channel_cube.csv", pd.read_sql_query(lead_sms_sql, con))

    # 5. Day-of-Week x Slot-Hour Heatmap (Page 2 Heatmap #2)
    day_time_sql = """
    SELECT
        dc.clinic_id,
        dc.clinic_name,
        doc.specialty,
        fa.day_of_week_num,
        fa.day_of_week,
        fa.slot_hour,
        fa.time_of_day_bucket,
        COUNT(*)                           AS scheduled_appointments,
        SUM(fa.is_completed)               AS completed_visits,
        SUM(fa.is_no_show)                 AS no_show_visits,
        SUM(fa.is_cancelled_same_day)      AS same_day_cancels,
        ROUND(SUM(fa.lost_revenue), 2)     AS slot_revenue_leakage
    FROM fact_appointments fa
    JOIN dim_clinics dc  ON dc.clinic_key  = fa.clinic_key
    JOIN dim_doctors doc ON doc.doctor_key = fa.doctor_key
    WHERE fa.is_scheduled = 0
    GROUP BY
        dc.clinic_id, dc.clinic_name, doc.specialty,
        fa.day_of_week_num, fa.day_of_week, fa.slot_hour, fa.time_of_day_bucket
    ORDER BY fa.day_of_week_num, fa.slot_hour, dc.clinic_id;
    """
    _save("bi_day_time_slot_heatmap.csv", pd.read_sql_query(day_time_sql, con))

    # 6. Upcoming Active Appointments Risk Worklist (Page 2 Action Table - zero PII!)
    worklist_cols = [
        "appointment_id",
        "patient_hash",
        "appointment_date",
        "appointment_datetime",
        "day_of_week",
        "time_of_day_bucket",
        "clinic_id",
        "clinic_name",
        "doctor_id",
        "doctor_name",
        "specialty",
        "appointment_type",
        "booking_channel",
        "booking_lead_days",
        "lead_time_bucket",
        "insurance_type",
        "age_group_at_appt",
        "distance_band",
        "sms_opt_in",
        "sms_reminder_status",
        "is_new_patient",
        "prior_resolved_appts",
        "prior_no_show_count",
        "prior_noshow_cohort",
        "consult_fee",
        "no_show_risk_score",
        "risk_tier",
        "expected_revenue_at_risk",
        "overbook_buffer_eligible",
        "recommended_action",
    ]
    _save("bi_upcoming_appointments_risk_worklist.csv", upcoming[worklist_cols])

    # 7. Scenario & Statistical Summary tables for dashboard KPI callouts
    _save("bi_roi_scenarios.csv", sim_df)
    _save("bi_statistical_tests.csv", chi_df)
    return counts


# ---------------------------------------------------------------------------
# Console report
# ---------------------------------------------------------------------------
def print_summary(chi_df: pd.DataFrame, mw: dict, model_metrics: dict,
                  upcoming: pd.DataFrame, sim_df: pd.DataFrame,
                  sim_ctx: dict, export_counts: dict[str, int]) -> None:
    pd.set_option("display.width", 150)
    pd.set_option("display.max_columns", 20)
    line = "=" * 86

    print(f"\n{line}\n1. CHI-SQUARE TESTS OF INDEPENDENCE (ranked by Cramer's V)\n{line}")
    cols = ["hypothesis_test", "n", "chi2", "dof", "p_value_display",
            "cramers_v", "effect_size_tier", "min_group_noshow_pct",
            "max_group_noshow_pct", "spread_pp"]
    print(chi_df[cols].to_string(index=False))

    print(f"\n{line}\n2. MANN-WHITNEY U TEST - BOOKING LEAD TIME (No-Show vs. Completed)\n{line}")
    print(f"  Lead-time distribution skewness : {mw['lead_time_skewness']:.3f} (right-skewed -> non-parametric test required)")
    print(f"  No-Show visits   (n={mw['n_no_show']:,}) : median = {mw['no_show_median_days']:.0f}d "
          f"(IQR {mw['no_show_iqr_days'][0]:.0f}-{mw['no_show_iqr_days'][1]:.0f}d), mean = {mw['no_show_mean_days']:.2f}d")
    print(f"  Completed visits (n={mw['n_completed']:,}) : median = {mw['completed_median_days']:.0f}d "
          f"(IQR {mw['completed_iqr_days'][0]:.0f}-{mw['completed_iqr_days'][1]:.0f}d), mean = {mw['completed_mean_days']:.2f}d")
    print(f"  Mann-Whitney U = {mw['mann_whitney_u']:,.0f} | p-value {mw['p_value_display']} | "
          f"P(Lead_NoShow > Lead_Completed) = {mw['common_language_effect_size']:.1%} | "
          f"Rank-Biserial r = {mw['rank_biserial_r']:+.4f}")

    print(f"\n{line}\n3. LEAKAGE-FREE LOGISTIC REGRESSION NO-SHOW RISK MODEL\n{line}")
    m = model_metrics
    at = m["at_threshold"]
    print(f"  Train : {m['train_period']} (n={m['train_rows']:,}, base rate={m['train_base_noshow_rate']:.2%})")
    print(f"  Test  : {m['test_period']} (n={m['test_rows']:,}, base rate={m['test_base_noshow_rate']:.2%})")
    print(f"  ROC-AUC (Train / Out-of-Time Test) : {m['train_roc_auc']:.4f} / {m['test_roc_auc']:.4f}")
    print(f"  PR-AUC  (Out-of-Time Test)         : {m['test_pr_auc']:.4f} (vs. {m['test_base_noshow_rate']:.4f} random baseline)")
    print(f"  Brier Score & Calibration          : Brier={m['test_brier_score']:.4f} "
          f"(mean pred={m['test_mean_predicted_prob']:.2%} vs. actual={m['test_base_noshow_rate']:.2%})")
    print(f"  Business-Optimized High-Risk Cutoff: tau* = {m['high_risk_threshold']:.2f} "
          f"(flags {at['flagged_appointments']:,} / {m['test_rows']:,} = {at['flagged_share_pct']:.1f}% of active slots)")
    print(f"  At tau*={m['high_risk_threshold']:.2f} -> Precision={at['precision']:.2%} "
          f"({at['lift_over_base_rate']:.2f}x lift) | Recall={at['recall']:.2%} | "
          f"Specificity={at['specificity']:.2%} | F1={at['f1_score']:.3f} | F2={at['f2_score']:.3f}")

    print("\n  Out-of-Time Holdout Risk-Tier Calibration:")
    print(pd.DataFrame(m["oot_tier_calibration"]).to_string(index=False))

    print("\n  Top Risk-Increasing Predictors (Odds Ratios, controlling for all covariates):")
    print(pd.DataFrame(m["top_positive_odds_ratios"]).to_string(index=False))
    print("\n  Top Protective Predictors (Odds Ratios):")
    print(pd.DataFrame(m["top_protective_odds_ratios"]).to_string(index=False))

    up_tiers = (
        upcoming.groupby("risk_tier", observed=True)
        .agg(
            scheduled_slots=("appointment_id", "count"),
            mean_risk_score=("no_show_risk_score", "mean"),
            gross_fee_value=("consult_fee", "sum"),
            expected_rev_at_risk=("expected_revenue_at_risk", "sum"),
            overbook_eligible_slots=("overbook_buffer_eligible", "sum"),
        )
        .reindex(["High Risk", "Medium Risk", "Low Risk"])
    )
    print(f"\n  Forward-Booked Active Schedule Scored (December 2026, n={len(upcoming):,}):")
    print(up_tiers.to_string())

    print(f"\n{line}\n4. BUSINESS IMPACT & ROI SIMULATION (Monthly & Annualized)\n{line}")
    print(f"  Baseline monthly no-show slot leakage : ${sim_ctx['baseline_monthly_noshow_lost_revenue']:,.2f}/mo")
    print(f"  Baseline monthly net revenue leakage  : ${sim_ctx['baseline_monthly_net_revenue_leakage']:,.2f}/mo "
          f"(incl. ${sim_ctx['baseline_monthly_unbilled_visit_leakage']:,.2f}/mo unbilled completed visits)")
    print(f"  Targeted cohort captures              : {sim_ctx['targeted_share_of_oot_noshows_pct']:.1f}% of all holdout no-shows\n")
    sim_cols = [
        "scenario",
        "targeted_appts_per_month",
        "overbooked_sessions_per_month",
        "recovered_visits_per_month",
        "gross_recovered_rev_monthly",
        "program_cost_monthly",
        "net_recovered_rev_monthly",
        "net_recovered_rev_annual",
        "projected_utilization_pct",
        "roi_multiple",
    ]
    print(sim_df[sim_cols].to_string(index=False))

    print(f"\n{line}\n5. BI-READY CSV EXPORTS ({EXPORTS_DIR})\n{line}")
    for fname, cnt in export_counts.items():
        print(f"  {fname:<46} {cnt:>8,} rows")


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    if not DB_PATH.exists():
        raise FileNotFoundError(f"{DB_PATH} not found - run scripts/02_etl_clean_and_load.py first.")

    with sqlite3.connect(DB_PATH) as con:
        log.info("Loading enriched appointment frame from %s", DB_PATH.name)
        df = load_modeling_frame(con)
        hist = df.loc[df["is_scheduled"] == 0].copy()

        log.info("Running Chi-Square and Mann-Whitney U statistical tests")
        chi_df = run_chi_square_suite(hist)
        mw_res = run_mann_whitney_lead_time(hist)

        log.info("Training and evaluating leakage-free Logistic Regression model")
        pipe, model_metrics, oot_test, _ = train_and_evaluate_model(df)

        log.info("Scoring upcoming 'Scheduled' appointments")
        upcoming = score_upcoming_appointments(df, pipe, model_metrics["high_risk_threshold"])

        log.info("Simulating business impact & ROI scenarios")
        sim_df, sim_ctx = simulate_business_impact(oot_test, con)

        log.info("Exporting BI-ready tables to %s", EXPORTS_DIR)
        export_counts = export_bi_tables(con, upcoming, chi_df, sim_df)

    upcoming_summary = (
        upcoming.groupby("risk_tier", observed=True)
        .agg(
            scheduled_slots=("appointment_id", "count"),
            mean_risk_score=("no_show_risk_score", "mean"),
            gross_consult_fees=("consult_fee", "sum"),
            expected_revenue_at_risk=("expected_revenue_at_risk", "sum"),
            overbook_eligible_slots=("overbook_buffer_eligible", "sum"),
        )
        .reindex(["High Risk", "Medium Risk", "Low Risk"])
        .reset_index()
        .to_dict(orient="records")
    )

    full_report = {
        "chi_square_tests": chi_df.to_dict(orient="records"),
        "mann_whitney_lead_time": mw_res,
        "logistic_regression_model": model_metrics,
        "upcoming_schedule_scoring": {
            "total_upcoming_scheduled": int(len(upcoming)),
            "total_expected_revenue_at_risk": round(float(upcoming["expected_revenue_at_risk"].sum()), 2),
            "tiers": upcoming_summary,
        },
        "business_impact_simulation": {
            "context": sim_ctx,
            "scenarios": sim_df.to_dict(orient="records"),
        },
        "bi_exports": export_counts,
    }
    report_path = PROCESSED_DIR / "phase4_stats_and_model_report.json"
    report_path.write_text(json.dumps(full_report, indent=2))
    log.info("Saved machine-readable Phase 4 report -> %s", report_path.name)

    print_summary(chi_df, mw_res, model_metrics, upcoming, sim_df, sim_ctx, export_counts)


if __name__ == "__main__":
    main()
