# Databricks Data Engineer Professional

✅ **Earned** — [credential](https://credentials.databricks.com/d9114e66-f556-4da1-a383-fc65cb512027#acc.8lQgipFn)

Study notes organized by the official exam sections, one folder per section.
The exam changed on **October 9, 2026**: the current guide has 9 sections
instead of 10, with new weights. 60 scored questions, 120 minutes, $200.
Source: the [official exam page](https://www.databricks.com/learn/certification/data-engineer-professional)
and its [exam guide (PDF, Oct 2026)](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf).

The folders below were laid out for the previous guide, so I map each
current section to the folder that covers it. Notebook counts include
setup notebooks.

| # | Official section (Oct 2026) | Weight | Folder | Notebooks | Start with |
|---|---|---|---|---|---|
| 1 | Developing Code for Data Processing using Python and SQL | 23% | [`01-developing-code-for-data-processing/`](01-developing-code-for-data-processing/) | 7 | [`00_setup.py`](01-developing-code-for-data-processing/00_setup.py) |
| 2 | Data Ingestion & Acquisition | 12% | [`02-data-ingestion-and-acquisition/`](02-data-ingestion-and-acquisition/) and [`04-data-sharing-and-federation/`](04-data-sharing-and-federation/) | 4 + 2 | [`03_auto_loader.py`](02-data-ingestion-and-acquisition/03_auto_loader.py) |
| 3 | Data Manipulation | 12% | [`03-data-transformation-cleansing-and-quality/`](03-data-transformation-cleansing-and-quality/) | 6 | [`03_expectations_and_quarantine.py`](03-data-transformation-cleansing-and-quality/03_expectations_and_quarantine.py) |
| 4 | Monitoring and Alerting | 10% | [`05-monitoring-and-alerting/`](05-monitoring-and-alerting/) | 3 | [`03_jobs_system_tables_and_alerts.py`](05-monitoring-and-alerting/03_jobs_system_tables_and_alerts.py) |
| 5 | Cost & Performance Optimization | 15% | [`06-cost-and-performance-optimisation/`](06-cost-and-performance-optimisation/) | 5 | [`01_file_layout_and_clustering.py`](06-cost-and-performance-optimisation/01_file_layout_and_clustering.py) |
| 6 | Ensuring Data Security and Compliance | 8% | [`07-data-security-and-compliance/`](07-data-security-and-compliance/) | 3 | [`02_row_filters_and_column_masks.py`](07-data-security-and-compliance/02_row_filters_and_column_masks.py) |
| 7 | Data Governance | 5% | [`08-data-governance/`](08-data-governance/) | 5 | [`01_unity_catalog_object_model.py`](08-data-governance/01_unity_catalog_object_model.py) |
| 8 | Debugging and Deploying | 10% | [`09-debugging-and-deploying/`](09-debugging-and-deploying/) | 3 | [`02_testing_pipelines.py`](09-debugging-and-deploying/02_testing_pipelines.py) |
| 9 | Data Modeling | 5% | [`10-data-modelling/`](10-data-modelling/) | 5 | [`01_medallion_and_star_schema.py`](10-data-modelling/01_medallion_and_star_schema.py) |

Half the exam (50%) is sections 1, 5 and 2: writing correct PySpark/SQL
processing code, making it cheap and fast, and getting data in. Master
those before polishing the 5% sections. The old "Data Sharing and
Federation" section is gone; sharing (now called OpenSharing in the guide)
and Lakehouse Federation moved into Data Ingestion & Acquisition.

**Not covered yet.** Objectives the October 2026 guide lists that no notebook
here demonstrates: the VARIANT type (`parse_json`, `variant_get`), AI
functions such as `ai_query`, Clean Rooms, ABAC policies with governed tags,
and Unity Catalog Metric Views. Read the docs for these until a notebook lands.

## Practice

- 🎯 [Timed DE Professional practice exams on TestHub](https://testlogichub.com) — same section taxonomy as these folders
- 🏗️ [lakehouse-starter](https://github.com/byambaa1982/lakehouse-starter) — hands-on lab environment (Lakeflow Spark Declarative Pipelines, formerly DLT; CDC/SCD2, Unity Catalog, bundles)
- 📖 [Official exam page](https://www.databricks.com/learn/certification/data-engineer-professional)
