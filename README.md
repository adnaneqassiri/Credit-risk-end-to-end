# Credit Risk Scoring: From Loan Data to API

An end-to-end machine learning project for predicting loan default risk. It brings together multi-table credit data, feature engineering, LightGBM training, PostgreSQL persistence, a FastAPI prediction service, and a small browser dashboard.

> **Project status:** the repository contains the application and pipeline code, but not the source dataset or trained model artifacts. Follow the setup notes below before starting the API.

## At a glance

- **Problem:** estimate the probability of a loan applicant defaulting.
- **Model:** LightGBM binary classifier, trained and evaluated with ROC AUC.
- **Data work:** merge application and historical credit tables; engineer applicant- and account-level features; preserve missingness signals.
- **Serving:** FastAPI endpoints for health checks, client generation and storage, client retrieval, model metadata, and prediction by client ID.
- **Storage and interface:** PostgreSQL `gold` table plus a browser dashboard for generating applicants and viewing risk results.

## Data model

The training data is based on the [Home Credit Default Risk dataset](https://www.kaggle.com/competitions/home-credit-default-risk/overview). The diagram below shows how applicant and historical account tables relate through their IDs.

![Home Credit dataset relationships across application, bureau, previous-loan, installment, and balance tables](imgs/image.png)

## How it works

1. Source tables are transformed and aggregated into final train and test datasets.
2. A stratified validation split is used to train a LightGBM classifier with class weighting and early stopping.
3. Training metrics and ROC curves are generated; the model, feature dtypes, and metadata are saved under `artifacts/model/`.
4. The API loads those artifacts, retrieves applicant features from PostgreSQL, aligns them to the model schema, and returns a default probability with a low, medium, or high risk band.
5. The frontend exercises the service through a simple applicant-generation and prediction workflow.

```mermaid
flowchart LR
    A[Home Credit source tables] --> B[Transform and aggregate]
    B --> C[Train and validate LightGBM]
    C --> D[Model and feature metadata]
    E[Applicant features] --> F[PostgreSQL gold table]
    D --> G[FastAPI prediction service]
    F --> G
    G --> H[Browser dashboard]
```

## Repository map

| Path | Purpose |
| --- | --- |
| `src/data/` | Source-table transformations, feature engineering, and feature selection |
| `src/pipelines/refresh_gold.py` | Build final datasets and refresh PostgreSQL data |
| `src/pipelines/training_pipeline.py` | Train the model and save model, metadata, and evaluation outputs |
| `src/pipelines/inference_pipeline.py` | Generate predictions for test data |
| `src/api/` | FastAPI routes, schemas, and prediction service |
| `src/ingestion/` | Incoming CSV scanning and archiving helpers |
| `src/db/` | PostgreSQL connection, table creation, and query helpers |
| `src/generator/` | Generate sample applicant records |
| `frontend/` | Lightweight prediction dashboard |
| `artifacts/` | Runtime model and report outputs (not committed) |

## Run locally

### 1. Install dependencies

Use Python 3.10 or newer, Docker, and Docker Compose. From the repository root:

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
python -m pip install pandas numpy scikit-learn lightgbm matplotlib pyarrow joblib fastapi uvicorn psycopg2-binary sqlalchemy
```

### 2. Prepare the data and database

Download the Home Credit competition data and place the CSV files where the project’s data transformation code expects them. The raw dataset is not included in this repository.

Start PostgreSQL:

```bash
docker compose up -d
```

Build the final datasets and refresh the `gold` table:

```bash
python -m src.pipelines.refresh_gold
```

### 3. Train the model

```bash
python -m src.pipelines.training_pipeline
```

This creates the model and metadata in `artifacts/model/`, and ROC plots in `artifacts/reports/`. The API expects these model artifacts to exist at startup.

### 4. Start the API and dashboard

In one terminal:

```bash
uvicorn src.api.main:app --reload
```

API docs: <http://127.0.0.1:8000/docs>  
Health check: <http://127.0.0.1:8000/health>

In another terminal, serve the project root:

```bash
python -m http.server 5500
```

Open <http://127.0.0.1:5500/frontend/>. The dashboard can generate a sample applicant, show its feature payload, and request a prediction by `SK_ID_CURR`.

## API surface

| Method | Route | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Check API health |
| `GET` | `/model/info` | Read model name, version, and feature count |
| `POST` | `/clients/generate` | Generate and store a sample applicant |
| `GET` | `/clients/{sk_id_curr}` | Retrieve an applicant by ID |
| `POST` | `/predict/by-id` | Predict risk for a stored applicant |

Example prediction request:

```bash
curl -X POST http://127.0.0.1:8000/predict/by-id \
  -H 'Content-Type: application/json' \
  -d '{"SK_ID_CURR": 100003}'
```

The response includes `prediction_score`, `risk_class`, `SK_ID_CURR`, and `model_version`. Risk bands are currently set in the prediction service: below `0.30` is LOW, below `0.60` is MEDIUM, and `0.60` or higher is HIGH.

## Evaluation and responsible use

The training pipeline reports ROC AUC on training and held-out validation data and saves ROC plots. No metric values or trained weights are checked into this repository, so a performance number should be reported only after running the pipeline on the intended dataset. The risk bands are application thresholds, not calibrated lending decisions. This project is a portfolio demonstration and is not a substitute for fairness, calibration, privacy, security, or regulatory review before real credit use.

## Next steps

- Add a reproducible dependency lockfile and dataset setup guide.
- Version the model artifacts and track validation metrics across runs.
- Add automated checks for feature schema, API behavior, and data quality.
- Evaluate calibration and subgroup performance before using scores for decisions.
