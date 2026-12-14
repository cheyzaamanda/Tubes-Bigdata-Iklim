"""
Tugas Besar Big Data — Integrasi AI / Machine Learning pada Data Warehouse (Schema `mart`)
Studi Kasus: Prediksi Kejadian Hari Hujan (`is_rainy_day`) di Indonesia (2010–2020)

Alur End-to-End (Warehouse -> ML -> Warehouse & Dashboard):
1. Membaca dataset fitur bersih & tervalidasi langsung dari PostgreSQL (`mart.fct_climate_daily`
   JOIN `mart.dim_station` JOIN `mart.dim_date`), hanya pada baris dengan observasi curah hujan
   valid (`rr IS NOT NULL`) agar label ground-truth akurat.
2. Split berbasis waktu (Time-Based Split — menghindari data leakage):
   - Train set : 2010–2018
   - Test set  : 2019–2020
3. Melatih & membandingkan 2 model klasifikasi:
   - Model Baseline : Logistic Regression (Pipeline StandardScaler + LogisticRegression)
   - Model Utama    : HistGradientBoostingClassifier (tree-based gradient boosting)
4. Menyimpan hasil evaluasi, feature importance, dan prediksi 2019–2020 kembali ke PostgreSQL:
   - `mart.ml_model_metrics`
   - `mart.ml_feature_importance`
   - `mart.ml_rain_predictions_test`
5. Menghasilkan laporan & 3 grafik evaluasi 300 DPI di `docs/` & `logs/`.
"""

from __future__ import annotations

import csv
import io
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg
from dotenv import load_dotenv
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    ConfusionMatrixDisplay,
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

LOGS_DIR = PROJECT_ROOT / "logs"
DOCS_DIR = PROJECT_ROOT / "docs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)
DOCS_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ML_Climate_Model")

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "db_tubes_iklim"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
}

FEATURE_COLS = [
    "tavg_imputed",
    "rh_avg_imputed",
    "ff_avg_imputed",
    "ss",
    "temp_range",
    "tavg_diff_prev_day",
    "tavg_7d_ma",
    "discomfort_index",
    "ddd_car_code",
    "elevation_m",
    "latitude",
    "longitude",
    "month",
    "is_rainy_season",
]

DDL_ML_TABLES = """
CREATE TABLE IF NOT EXISTS mart.ml_model_metrics (
    model_name          TEXT PRIMARY KEY,
    train_rows          BIGINT NOT NULL,
    test_rows           BIGINT NOT NULL,
    accuracy            NUMERIC(6, 4) NOT NULL,
    precision_score     NUMERIC(6, 4) NOT NULL,
    recall_score        NUMERIC(6, 4) NOT NULL,
    f1_score            NUMERIC(6, 4) NOT NULL,
    roc_auc             NUMERIC(6, 4) NOT NULL,
    train_duration_s    NUMERIC(8, 3) NOT NULL,
    trained_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS mart.ml_feature_importance (
    feature_name        TEXT PRIMARY KEY,
    importance_mean     NUMERIC(8, 5) NOT NULL,
    importance_std      NUMERIC(8, 5) NOT NULL,
    rank_order          INTEGER NOT NULL,
    model_name          TEXT NOT NULL,
    trained_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS mart.ml_rain_predictions_test (
    station_id          INTEGER NOT NULL,
    date                DATE NOT NULL,
    year                SMALLINT NOT NULL,
    month               SMALLINT NOT NULL,
    province_name       TEXT NOT NULL,
    elevation_zone      TEXT NOT NULL,
    actual_rainy        BOOLEAN NOT NULL,
    pred_rainy          BOOLEAN NOT NULL,
    rain_probability    NUMERIC(6, 4) NOT NULL,
    is_correct          BOOLEAN NOT NULL,
    model_name          TEXT NOT NULL,
    PRIMARY KEY (station_id, date)
);
"""


def load_ml_dataset_from_postgres() -> pd.DataFrame:
    """Mengambil dataset fitur dari schema `mart` PostgreSQL (hanya baris dengan label rr valid)."""
    sql = """
    SELECT
        f.station_id,
        f.date,
        d.year,
        d.month,
        CASE WHEN d.season_name = 'musim_hujan' THEN 1 ELSE 0 END AS is_rainy_season,
        s.province_name,
        s.elevation_zone,
        s.latitude::DOUBLE PRECISION              AS latitude,
        s.longitude::DOUBLE PRECISION             AS longitude,
        COALESCE(s.elevation_m, 0)::DOUBLE PRECISION AS elevation_m,
        f.tavg_imputed::DOUBLE PRECISION          AS tavg_imputed,
        f.rh_avg_imputed::DOUBLE PRECISION        AS rh_avg_imputed,
        f.ff_avg_imputed::DOUBLE PRECISION        AS ff_avg_imputed,
        f.ss::DOUBLE PRECISION                    AS ss,
        f.temp_range::DOUBLE PRECISION            AS temp_range,
        f.tavg_diff_prev_day::DOUBLE PRECISION    AS tavg_diff_prev_day,
        f.tavg_7d_ma::DOUBLE PRECISION            AS tavg_7d_ma,
        f.discomfort_index::DOUBLE PRECISION      AS discomfort_index,
        f.ddd_car_code::INTEGER                   AS ddd_car_code,
        CASE WHEN f.is_rainy_day THEN 1 ELSE 0 END AS target_rainy
    FROM mart.fct_climate_daily f
    JOIN mart.dim_station s ON f.station_id = s.station_id
    JOIN mart.dim_date    d ON f.date = d.date
    WHERE f.rr IS NOT NULL;
    """
    logger.info("[ML] Memuat fitur dari PostgreSQL (mart.fct_climate_daily + dim_station + dim_date)...")
    t0 = time.perf_counter()
    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
    df = pd.DataFrame(rows, columns=cols)
    logger.info("[ML] Data termuat: %s baris, %d kolom dalam %.2f detik.", f"{len(df):,}", len(cols), time.perf_counter() - t0)
    return df


def save_results_to_postgres(
    metrics_df: pd.DataFrame,
    fi_df: pd.DataFrame,
    pred_df: pd.DataFrame,
) -> None:
    """Menyimpan metrik, feature importance, dan prediksi 2019–2020 kembali ke schema `mart` PostgreSQL."""
    logger.info("[ML] Menyimpan hasil model & prediksi ke PostgreSQL schema `mart`...")
    trained_at = datetime.now(timezone.utc).isoformat()
    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL_ML_TABLES)
            cur.execute("TRUNCATE TABLE mart.ml_model_metrics, mart.ml_feature_importance, mart.ml_rain_predictions_test;")

            for r in metrics_df.itertuples(index=False):
                cur.execute(
                    """
                    INSERT INTO mart.ml_model_metrics (
                        model_name, train_rows, test_rows, accuracy, precision_score,
                        recall_score, f1_score, roc_auc, train_duration_s, trained_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        r.model_name, int(r.train_rows), int(r.test_rows),
                        float(r.accuracy), float(r.precision), float(r.recall),
                        float(r.f1_score), float(r.roc_auc), float(r.train_duration_s), trained_at,
                    ),
                )

            for r in fi_df.itertuples(index=False):
                cur.execute(
                    """
                    INSERT INTO mart.ml_feature_importance (
                        feature_name, importance_mean, importance_std, rank_order, model_name, trained_at
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        r.feature_name, float(r.importance_mean), float(r.importance_std),
                        int(r.rank_order), r.model_name, trained_at,
                    ),
                )

            # Muat tabel prediksi cepat menggunakan PostgreSQL COPY
            buf = io.StringIO()
            pred_df.to_csv(buf, index=False, quoting=csv.QUOTE_MINIMAL)
            buf.seek(0)
            copy_sql = (
                "COPY mart.ml_rain_predictions_test ("
                "station_id, date, year, month, province_name, elevation_zone, "
                "actual_rainy, pred_rainy, rain_probability, is_correct, model_name"
                ") FROM STDIN WITH (FORMAT csv, HEADER true)"
            )
            with cur.copy(copy_sql) as copy:
                while True:
                    chunk = buf.read(1024 * 1024)
                    if not chunk:
                        break
                    copy.write(chunk)
        conn.commit()
    logger.info("[ML] Tersimpan di PostgreSQL: ml_model_metrics (%d), ml_feature_importance (%d), ml_rain_predictions_test (%s).",
                len(metrics_df), len(fi_df), f"{len(pred_df):,}")


def main() -> None:
    df = load_ml_dataset_from_postgres()

    # Time-based split: Train 2010–2018, Test 2019–2020
    train_df = df[df["year"] <= 2018].copy()
    test_df = df[df["year"] >= 2019].copy()

    # Median imputasi (fit HANYA pada train_df untuk mencegah data leakage)
    train_medians = train_df[FEATURE_COLS].median()
    X_train = train_df[FEATURE_COLS].fillna(train_medians)
    y_train = train_df["target_rainy"].to_numpy()
    X_test = test_df[FEATURE_COLS].fillna(train_medians)
    y_test = test_df["target_rainy"].to_numpy()

    logger.info("[ML] Time-Based Split -> Train (2010–2018): %s baris | Test (2019–2020): %s baris",
                f"{len(X_train):,}", f"{len(X_test):,}")

    models = {
        "LogisticRegression (Baseline)": make_pipeline(
            StandardScaler(),
            LogisticRegression(max_iter=500, random_state=42),
        ),
        "HistGradientBoosting (Main)": HistGradientBoostingClassifier(
            max_iter=200,
            max_depth=8,
            learning_rate=0.08,
            random_state=42,
        ),
    }

    metrics_rows = []
    roc_curves = {}
    best_model_name = "HistGradientBoosting (Main)"
    best_probs = None
    best_preds = None
    best_model = None

    for name, clf in models.items():
        logger.info("[ML] Melatih model: %s ...", name)
        t0 = time.perf_counter()
        clf.fit(X_train, y_train)
        train_dur = time.perf_counter() - t0

        probs = clf.predict_proba(X_test)[:, 1]
        preds = (probs >= 0.5).astype(int)

        acc = accuracy_score(y_test, preds)
        prec = precision_score(y_test, preds, zero_division=0)
        rec = recall_score(y_test, preds, zero_division=0)
        f1 = f1_score(y_test, preds, zero_division=0)
        auc = roc_auc_score(y_test, probs)

        fpr, tpr, _ = roc_curve(y_test, probs)
        roc_curves[name] = (fpr, tpr, auc)

        metrics_rows.append({
            "model_name": name,
            "train_rows": len(X_train),
            "test_rows": len(X_test),
            "accuracy": round(acc, 4),
            "precision": round(prec, 4),
            "recall": round(rec, 4),
            "f1_score": round(f1, 4),
            "roc_auc": round(auc, 4),
            "train_duration_s": round(train_dur, 3),
        })
        logger.info(
            "[ML] %s -> Acc=%.4f | Prec=%.4f | Rec=%.4f | F1=%.4f | AUC=%.4f (%.2fs)",
            name, acc, prec, rec, f1, auc, train_dur,
        )

        if name == best_model_name:
            best_probs = probs
            best_preds = preds
            best_model = clf

    metrics_df = pd.DataFrame(metrics_rows)
    metrics_df.to_csv(LOGS_DIR / "ml_model_metrics.csv", index=False)

    # Permutation Feature Importance pada sampel 20.000 baris test agar cepat & akurat
    logger.info("[ML] Menghitung Permutation Feature Importance pada %s...", best_model_name)
    rng = np.random.default_rng(42)
    sample_idx = rng.choice(len(X_test), size=min(20000, len(X_test)), replace=False)
    perm = permutation_importance(
        best_model, X_test.iloc[sample_idx], y_test[sample_idx],
        n_repeats=5, random_state=42, scoring="roc_auc", n_jobs=-1,
    )
    fi_df = pd.DataFrame({
        "feature_name": FEATURE_COLS,
        "importance_mean": np.round(perm.importances_mean, 5),
        "importance_std": np.round(perm.importances_std, 5),
    }).sort_values("importance_mean", ascending=False).reset_index(drop=True)
    fi_df["rank_order"] = fi_df.index + 1
    fi_df["model_name"] = best_model_name
    fi_df.to_csv(LOGS_DIR / "ml_feature_importance.csv", index=False)

    # Siapkan DataFrame prediksi test set (2019–2020) untuk PostgreSQL & Power BI
    pred_df = pd.DataFrame({
        "station_id": test_df["station_id"].astype(int).to_numpy(),
        "date": test_df["date"].astype(str).to_numpy(),
        "year": test_df["year"].astype(int).to_numpy(),
        "month": test_df["month"].astype(int).to_numpy(),
        "province_name": test_df["province_name"].astype(str).to_numpy(),
        "elevation_zone": test_df["elevation_zone"].astype(str).to_numpy(),
        "actual_rainy": (y_test == 1),
        "pred_rainy": (best_preds == 1),
        "rain_probability": np.round(best_probs, 4),
        "is_correct": (y_test == best_preds),
        "model_name": best_model_name,
    })

    # Simpan ke PostgreSQL schema `mart`
    save_results_to_postgres(metrics_df, fi_df, pred_df)

    # =========================================================================
    # GRAFIK 1: Confusion Matrix (300 DPI)
    # =========================================================================
    cm = confusion_matrix(y_test, best_preds)
    fig, ax = plt.subplots(figsize=(6, 5), dpi=300)
    disp = ConfusionMatrixDisplay(confusion_matrix=cm, display_labels=["Tidak Hujan", "Hujan"])
    disp.plot(ax=ax, cmap="Blues", values_format=",d", colorbar=False)
    ax.set_title(f"Confusion Matrix — {best_model_name}\n(Test Set 2019–2020: {len(y_test):,} observasi)", fontweight="bold", pad=12)
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_ml_confusion_matrix.png", dpi=300)
    plt.close()

    # =========================================================================
    # GRAFIK 2: Kurva ROC Perbandingan 2 Model (300 DPI)
    # =========================================================================
    plt.figure(figsize=(7, 5), dpi=300)
    colors = ["#64748B", "#0D9488"]
    for (name, (fpr, tpr, auc)), col in zip(roc_curves.items(), colors):
        plt.plot(fpr, tpr, linewidth=2.4, color=col, label=f"{name} (AUC = {auc:.4f})")
    plt.plot([0, 1], [0, 1], linestyle="--", color="#CBD5E1", label="Random Guess (AUC = 0.50)")
    plt.title("Kurva ROC Prediksi Hari Hujan (Test Set 2019–2020)", fontsize=12, fontweight="bold", pad=10)
    plt.xlabel("False Positive Rate (FPR)")
    plt.ylabel("True Positive Rate (TPR)")
    plt.legend(loc="lower right", frameon=True)
    plt.grid(True, linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_ml_roc_curve.png", dpi=300)
    plt.close()

    # =========================================================================
    # GRAFIK 3: Top-10 Feature Importance (300 DPI)
    # =========================================================================
    top_fi = fi_df.head(10).iloc[::-1]
    plt.figure(figsize=(8, 5), dpi=300)
    plt.barh(top_fi["feature_name"], top_fi["importance_mean"], xerr=top_fi["importance_std"], color="#1E3A5F", capsize=4)
    plt.title(f"Top-10 Fitur Paling Berpengaruh — {best_model_name}\n(Permutation Importance berbasis ROC-AUC)", fontweight="bold", pad=10)
    plt.xlabel("Penurunan ROC-AUC saat Fitur Diacak (Importance)")
    plt.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_ml_feature_importance.png", dpi=300)
    plt.close()

    # Tulis ringkasan Markdown untuk laporan
    md = [
        "# Ringkasan Model AI / Machine Learning — Prediksi Hari Hujan (`is_rainy_day`)",
        "",
        f"- **Sumber Fitur:** PostgreSQL `mart.fct_climate_daily` JOIN `mart.dim_station` JOIN `mart.dim_date` (`rr IS NOT NULL`).",
        f"- **Skema Evaluasi:** Time-Based Split — Train 2010–2018 (`{len(X_train):,}` baris), Test 2019–2020 (`{len(X_test):,}` baris).",
        "",
        "## Perbandingan Kinerja Model",
        "",
        "| Model | Accuracy | Precision | Recall | F1-Score | ROC-AUC | Waktu Latih |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in metrics_df.itertuples(index=False):
        md.append(f"| {r.model_name} | {r.accuracy:.4f} | {r.precision:.4f} | {r.recall:.4f} | {r.f1_score:.4f} | {r.roc_auc:.4f} | {r.train_duration_s:.2f}s |")
    md += [
        "",
        "## Top-5 Fitur Paling Berpengaruh",
        "",
        "| Peringkat | Nama Fitur | Importance (ROC-AUC) |",
        "| --- | --- | --- |",
    ]
    for r in fi_df.head(5).itertuples(index=False):
        md.append(f"| {r.rank_order} | `{r.feature_name}` | {r.importance_mean:.5f} ± {r.importance_std:.5f} |")
    (DOCS_DIR / "ml_model_summary.md").write_text("\n".join(md), encoding="utf-8")

    print("\n=== RINGKASAN EVALUASI MODEL AI/ML ===")
    print(metrics_df.to_string(index=False))
    print("\n=== TOP-5 FEATURE IMPORTANCE ===")
    print(fi_df.head(5)[["rank_order", "feature_name", "importance_mean"]].to_string(index=False))
    print("\nOutput tersimpan di PostgreSQL (`mart.ml_*`), `logs/ml_*.csv`, dan 3 grafik di `docs/fig_ml_*.png`.")


if __name__ == "__main__":
    main()
