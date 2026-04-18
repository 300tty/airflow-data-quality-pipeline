markdown
# Data Quality Monitoring & Batch ETL with Apache Airflow

**A production-ready data quality monitoring and batch ETL pipeline orchestrated by Apache Airflow.**

## 🎯 Project Overview

This project implements an automated data quality monitoring system for customer behavior data:

- **Orchestration**: Airflow DAG schedules daily runs at 2 AM
- **Data Quality Checks**: Null rate, row count, negative values, and uniqueness validation
- **Alerting**: Email notifications on failure with automatic retries
- **ETL Processing**: Batch aggregation by product category
- **Observability**: All quality results logged to PostgreSQL for audit and trend analysis

## 🛠️ Tech Stack

| Category | Technology | Version |
|----------|------------|---------|
| Orchestration | Apache Airflow | 2.7.0 |
| Database | PostgreSQL | 15 |
| Processing | Python 3.8, Pandas | - |
| Containerization | Docker, Docker Compose | - |
| Message Broker | Redis | 7 |

## 🏗️ Architecture
┌─────────────────────────────────────────────────────────────────────────────┐
│ Airflow Scheduler │
│ (Daily at 2:00 AM) │
└─────────────────────────────────────────────────────────────────────────────┘
│
▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ DAG: data_pipeline │
│ │
│ ┌─────────┐ ┌─────────────────────┐ ┌─────────────────────┐ │
│ │ start │───►│ create_quality_table │───►│ data_quality_check │ │
│ └─────────┘ └─────────────────────┘ └─────────────────────┘ │
│ │ │
│ ▼ │
│ ┌─────────────────────┐ │
│ │ spark_etl │ │
│ │ (batch aggregation)│ │
│ └─────────────────────┘ │
│ │ │
│ ▼ │
│ ┌─────────┐ ┌─────────────────────┐ ┌─────────────────────┐ │
│ │ end │◄───│ cleanup_old_data │◄───│ check_etl_result │ │
│ └─────────┘ └─────────────────────┘ └─────────────────────┘ │
│ │
└─────────────────────────────────────────────────────────────────────────────┘
│
▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ PostgreSQL Database │
│ ┌─────────────────────────┐ ┌─────────────────────────────────────┐ │
│ │ quality_log │ │ product_stats │ │
│ │ - check_name │ │ - product_preference │ │
│ │ - status (PASS/FAIL) │ │ - count │ │
│ │ - message │ │ - created_at │ │
│ │ - check_time │ │ │ │
│ └─────────────────────────┘ └─────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘

text

## 📂 Project Structure
airflow_project/
├── docker-compose.yml # Airflow + PostgreSQL + Redis
├── dags/
│ └── data_pipeline_dag.py # Main DAG definition
├── scripts/
│ ├── quality_check.py # Data quality module
│ └── spark_etl.py # ETL processing
├── data/
│ └── customer_behavior_dataset.csv # Source data (1000 rows)
├── init.sql # Table creation scripts
└── README.md # This file

text

## 🚀 Quick Start

### Prerequisites

- Docker Desktop
- 8GB+ RAM recommended
- Ports 8080, 5432, 6379 available

### Step 1: Start All Services

```bash
cd airflow_project
docker-compose up -d

Step 2: Access Airflow UI
text
http://localhost:8080
Username: admin
Password: admin

Step 3: Trigger the DAG
Find data_pipeline in the DAGs list

Click the ▶️ button → "Trigger DAG"

Monitor execution in Grid/Graph view

Step 4: Verify Results
bash
docker exec -it postgres psql -U airflow -d airflow -c "
SELECT check_name, status, message 
FROM quality_log 
ORDER BY check_time DESC 
LIMIT 10;
"

✅ Data Quality Checks
Check	Description	Threshold	Failure Action
Null Rate	Per-column null percentage	< 5%	Mark FAILED, block downstream
Row Count	Daily record volume	> 800 rows	Mark FAILED, block downstream
Negative Values	Numeric columns	0 negatives	Mark FAILED, block downstream
Uniqueness	CustomerID duplicates	No duplicates	Mark WARNING, continue

📊 ETL Output
product_preference	count
Apparel	190
Electronics	179
Beauty	144
Books	131
Sports	128
Home & Kitchen	120
🔧 DAG Configuration
Schedule
python
schedule_interval='0 2 * * *'  # Daily at 2:00 AM
Task Dependencies
python
start_task >> create_quality_table_task >> quality_check_task >> spark_etl_task >> check_etl_task >> cleanup_task >> end_task

🧠 Key Design Decisions
Decision	Reason
Airflow for orchestration	Built-in task dependencies, retries, monitoring
Quality checks before ETL	"Shift left" - catch bad data early
PostgreSQL for logging	ACID compliance, easy querying
CeleryExecutor	Distributed execution, scalability
Docker Compose	Reproducible environment

👨‍💻 Author

300tty
GitHub: github.com/300tty

MSc in Data Engineering, EFREI Paris

