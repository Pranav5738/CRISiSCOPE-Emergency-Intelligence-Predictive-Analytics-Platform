# CRISiSCOPE: Emergency Intelligence & Predictive Analytics Platform

![Project architecture](Images/architecture.png)

[![Python](https://img.shields.io/badge/Python-3.7+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Redshift-232F3E?logo=amazonaws&logoColor=white)](https://aws.amazon.com/)
[![Power BI](https://img.shields.io/badge/Power%20BI-Dashboard-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![scikit-learn](https://img.shields.io/badge/scikit--learn-Machine%20Learning-F7931E?logo=scikitlearn&logoColor=white)](https://scikit-learn.org/)

> An end-to-end data engineering and machine learning portfolio project that transforms multilingual emergency messages into categorized needs, urgency levels, warehouse-ready records, and business intelligence insights.

## Table of Contents

- [Project Summary](#project-summary)
- [Objectives](#objectives)
- [Key Outcomes](#key-outcomes)
- [System Architecture](#system-architecture)
- [Data Pipeline](#data-pipeline)
- [Machine Learning Approach](#machine-learning-approach)
- [Data Model](#data-model)
- [Dashboard Results](#dashboard-results)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Dataset](#dataset)
- [Getting Started](#getting-started)
- [Usage](#usage)
- [Limitations and Future Work](#limitations-and-future-work)
- [Author](#author)

## Project Summary

Emergency requests are increasingly received through digital channels, but manually reading, categorizing, and prioritizing them is slow and difficult to scale. **CRISiSCOPE** is a proof-of-concept platform that demonstrates how an emergency-message pipeline can:

1. Ingest raw multilingual messages.
2. Validate data quality.
3. Classify the message into relevant aid categories.
4. Estimate emergency urgency.
5. Store dimensional data in a cloud data warehouse.
6. Present trends and operational insights through a Power BI dashboard.

The project combines data engineering, batch orchestration, distributed analytics, NLP preprocessing, multi-output machine learning, cloud storage, warehousing, and BI.

## Objectives

- Build a complete emergency-intelligence data pipeline from ingestion to visualization.
- Clean and standardize multilingual disaster-response data.
- Train a machine-learning model to predict multiple emergency needs for each message.
- Assign **Low**, **Medium**, **High**, or **N/A** urgency based on the number of predicted categories.
- Apply a data-quality gate before downstream processing.
- Store the refined data in a dimensional star-schema model.
- Automate the workflow using Apache Airflow.
- Demonstrate analytical insights using PySpark and a Power BI dashboard.
- Create a reusable, end-to-end machine-learning workflow suitable for future productionization.

## Key Outcomes

- Implemented an hourly Airflow DAG with five sequential tasks.
- Designed staging, processing, refined, warehouse, exploratory, and consumption zones.
- Built a `CountVectorizer -> TF-IDF -> MultiOutputClassifier(RandomForest)` prediction pipeline.
- Exported the trained pipeline with `joblib` for reusable inference.
- Reduced the transactional message data into one fact table and three dimension tables.
- Created a Power BI dashboard for emergency trends, language distribution, labeling, and category analysis.
- Demonstrated exploratory and statistical analysis with PySpark.
- Produced sample CSV snapshots for every major data layer.

## System Architecture

The architecture separates ingestion, production processing, storage, machine learning, warehousing, analytics, and consumption.

![Solution architecture](Images/architecture.png)

### Data Flow

1. An emergency message application submits the message, language, date, and optional user-provided categories.
2. Raw data is stored in the AWS S3 **staging** layer.
3. Apache Airflow runs the data-quality task and moves validated records to **processing**.
4. The multi-output ML pipeline predicts relevant emergency categories.
5. The system derives an emergency level and stores the refined record set.
6. Data is transformed into a star schema and loaded into Amazon Redshift.
7. Analysts and business users query the warehouse or consume the Power BI dashboard.
8. Periodic offline copies support exploratory data analysis and future model retraining.

## Data Pipeline

![Apache Airflow DAG](Images/dag.png)

The DAG is named `Msg_Classifier` and is scheduled hourly. It contains the following tasks:

| Task | Responsibility |
|---|---|
| `Start_DAG` | Marks the beginning of the pipeline |
| `Data_quality_check` | Verifies required columns and rejects rows with missing or invalid dates/messages |
| `ML_predictions` | Loads the trained pipeline, predicts categories, and calculates urgency |
| `Load_into_DWH` | Converts warehouse keys and appends fact data to Amazon Redshift |
| `End_DAG` | Marks the successful end of the pipeline |

The orchestration flow is:

```text
Start_DAG
  -> Data_quality_check
  -> ML_predictions
  -> Load_into_DWH
  -> End_DAG
```

### Emergency-Level Logic

The project uses the number of predicted categories to assign urgency:

| Predicted Category Count | Emergency Level |
|---|---|
| 0 | N/A |
| 1 | Low |
| 2-3 | Medium |
| 4 or more | High |

This rule is simple and explainable, but it is explicitly documented as a proof-of-concept that may need a more sophisticated scoring model in production.

## Machine Learning Approach

The project uses a supervised, multi-label classification strategy. Each emergency message can belong to several categories simultaneously.

### Feature Engineering

- Normalize text using regular expressions and lowercase conversion.
- Remove non-alphanumeric characters.
- Tokenize the message.
- Remove English stopwords.
- Apply Porter stemming and WordNet lemmatization.
- Convert text into word features using `CountVectorizer`.
- Apply TF-IDF weighting.

### Model

```text
Text
  -> CountVectorizer
  -> TF-IDF Transformer
  -> MultiOutputClassifier
  -> RandomForestClassifier for each target
```

The training notebook evaluates 34 target labels using per-label precision, recall, and F1-score. Across the reported label table, the mean values were approximately:

| Metric | Notebook Mean |
|---|---:|
| Precision | 0.855 |
| Recall | 0.744 |
| F1-score | 0.756 |

These values are exploratory notebook results, not a production benchmark. Performance should be revalidated on a reproducible held-out test set before real-world deployment.

### Example Prediction

For each submitted message:

1. Preserve labeled records in the source dataset.
2. Predict categories for unlabeled records.
3. Combine message metadata with binary category predictions.
4. Count positive category predictions.
5. Derive `N/A`, `Low`, `Medium`, or `High` urgency.

### ML Notebooks

| Notebook | Purpose |
|---|---|
| `Data Augmentation.ipynb` | Enriches source data for the platform use case |
| `Data Cleaning.ipynb` | Removes redundant records and columns and exports cleaned data |
| `Exploratory Data Analysis with Spark.ipynb` | Performs PySpark and Spark SQL analysis |
| `ML Model Building.ipynb` | Builds and evaluates the multi-output prediction pipeline |
| `Prediction Illustration.ipynb` | Demonstrates prediction using a serialized pipeline |

## Data Model

The warehouse output follows a star schema:

![Star schema data model](Images/data_model.png)

### Fact Table

`Msg_Fact` contains the message identifier, date key, language key, category/urgency key, labeled status, message text, and binary fields for every response category.

### Dimension Tables

| Table | Primary Information |
|---|---|
| `Date_Dim` | Date and `date_ID` |
| `Lang_Dim` | Language code and `language_ID` |
| `Cat_Dim` | Emergency category level and `category_ID` |

### Consumption Query

```sql
SELECT
    mf.*,
    dd.date,
    ld.language,
    cd.category
FROM Msg_Fact AS mf
LEFT JOIN Date_Dim AS dd
    ON mf.date_ID = dd.date_ID
LEFT JOIN Lang_Dim AS ld
    ON mf.language_ID = ld.language_ID
LEFT JOIN Cat_Dim AS cd
    ON mf.category_ID = cd.category_ID;
```

## Dashboard Results

The Power BI dashboard provides operational and analytical views of emergency-message trends.

![Power BI emergency dashboard](Images/Dashboard.png)

### Dashboard Insights

- Displays message volume over a date range.
- Compares labeled and unlabeled messages.
- Compares related and unrelated messages.
- Breaks messages down by language.
- Separates low, medium, and high emergency counts.
- Uses a treemap to identify the leading emergency topics.
- Highlights time trends, including a sharp increase in message volume in 2020 within the sample dashboard data.

### Demonstrated Dashboard Totals

| Emergency Level | Number of Tickets |
|---|---:|
| Low | 4,603 |
| Medium | 3,700 |
| High | 9,702 |

## Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Distributed Processing | Apache Spark, PySpark, Spark SQL |
| Orchestration | Apache Airflow |
| Machine Learning | scikit-learn, Random Forest, MultiOutputClassifier |
| NLP | NLTK, CountVectorizer, TF-IDF |
| Cloud Storage | Amazon S3 |
| Data Warehouse | Amazon Redshift |
| Business Intelligence | Microsoft Power BI |
| Development | Jupyter Notebook, GitHub |
| Serialization | joblib |
| Data Manipulation | pandas, NumPy |

## Repository Structure

```text
.
├── dags/
│   ├── etl.py                         # Airflow DAG and pipeline tasks
│   └── Helpers.py                     # NLP and warehouse-key helpers
├── data/
│   ├── Staging.csv                    # Raw-stage sample
│   ├── Processing.csv                 # Validated-stage sample
│   ├── Refined.csv                    # ML-enriched sample
│   ├── Msg_Fact.csv                   # Fact-table sample
│   ├── Date_Dim.csv                   # Date dimension
│   ├── Lang_Dim.csv                   # Language dimension
│   └── Cat_Dim.csv                    # Emergency category dimension
├── notebooks/
│   ├── Data Augmentation.ipynb
│   ├── Data Cleaning.ipynb
│   ├── Exploratory Data Analysis with Spark.ipynb
│   ├── ML Model Building.ipynb
│   └── Prediction Illustration.ipynb
├── Images/
│   ├── architecture.png
│   ├── dag.png
│   ├── data_model.png
│   └── Dashboard.png
├── MessagesDashboard.pbix             # Editable Power BI report
└── README.md
```

## Dataset

The project uses the **Multilingual Disaster Response Messages** dataset. It contains emergency messages, language information, and category labels across disaster-response topics.

- Kaggle dataset: https://www.kaggle.com/datasets/landlord/multilingual-disaster-response-messages
- Repository samples: [data/](data/)
- Refined example: [data/Refined.csv](data/Refined.csv)

The data in this repository is provided as working project samples. Production use requires review of the original dataset's license, freshness, quality, and privacy requirements.

## Getting Started

### Prerequisites

- Python 3.7 or later
- Jupyter Notebook or JupyterLab
- Apache Spark for the distributed EDA notebook
- Apache Airflow for DAG execution
- AWS credentials and provisioned S3/Redshift resources for the cloud pipeline
- Microsoft Power BI Desktop for editing `MessagesDashboard.pbix`

### Install Common Python Packages

```bash
python -m pip install pandas numpy nltk scikit-learn pyspark joblib sqlalchemy s3fs smart-open apache-airflow
python -m nltk.downloader stopwords wordnet
```

Package versions should be aligned to the Python, Spark, and Airflow environments used for execution.

### Run the Analysis and Modeling Notebooks

```bash
jupyter lab
```

Open the notebooks in the following order:

1. `Data Augmentation.ipynb`
2. `Data Cleaning.ipynb`
3. `Exploratory Data Analysis with Spark.ipynb`
4. `ML Model Building.ipynb`
5. `Prediction Illustration.ipynb`

## Usage

### Run the Airflow Pipeline

1. Place the project `dags/` directory under the Airflow DAGs folder.
2. Configure AWS credentials and S3 bucket/object variables in `dags/etl.py`.
3. Configure the Redshift SQLAlchemy connection and target table.
4. Start the Airflow scheduler and webserver.
5. Enable `Msg_Classifier`.
6. Review task logs and pipeline data-quality outcomes.

### Important Configuration

The current Airflow scripts contain placeholders for cloud credentials, bucket names, object keys, Redshift connection details, and table names. These values must be supplied through Airflow Connections and Variables or environment variables before deployment. Do not commit secrets to source control.

### Reuse the ML Pipeline

The model-building notebook serializes a prediction pipeline to `Prediction_Pipeline.joblib`. The prediction notebook loads this artifact and demonstrates inference on sample message text.

### View the BI Report

Open [MessagesDashboard.pbix](MessagesDashboard.pbix) in Power BI Desktop. Connect or refresh the report against the warehouse or an equivalent star-schema data source.

## Limitations and Future Work

- Add source-level schemas and automated schema validation.
- Move credentials and environment configuration out of code.
- Replace `append` loading with idempotent and incremental loading.
- Implement partitioned S3 storage and lifecycle policies.
- Add unit, integration, data-quality, and model-monitoring tests.
- Track experiment metrics and model lineage with MLflow or a comparable tool.
- Evaluate balanced multi-label metrics, class imbalance, and calibration.
- Add confidence scores and threshold tuning for category predictions.
- Replace category-count urgency rules with a context-aware risk model.
- Add near-real-time ingestion, streaming processing, and alerting.
- Retrain models automatically as new labeled data becomes available.
- Add multilingual stopword handling and language-specific NLP preprocessing.
- Address privacy, responsible-AI, security, and human-overrides requirements.
- Add CI/CD for notebooks, DAGs, tests, infrastructure, and BI assets.

## Author

**CRISiSCOPE Project**

For collaboration, model improvements, pipeline enhancements, or architecture discussions, use the GitHub repository issues or contact the maintainer through GitHub.
