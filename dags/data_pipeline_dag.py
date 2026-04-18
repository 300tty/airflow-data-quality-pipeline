"""
Airflow DAG - 数据管道调度
功能：
1. 数据质量检查
2. Spark ETL任务（模拟版）
3. 失败告警
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
import sys
import os
import psycopg2
import pandas as pd

# 添加脚本路径
sys.path.append('/opt/airflow/scripts')
import quality_check

# 默认参数
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['alert@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 定义DAG
dag = DAG(
    'data_pipeline',
    default_args=default_args,
    description='Data Pipeline with Quality Checks',
    schedule_interval='0 2 * * *',  # 每天凌晨2点运行
    catchup=False,
    tags=['data_pipeline', 'quality_check', 'spark'],
)

# 任务1: 开始任务（虚拟）
start_task = DummyOperator(
    task_id='start',
    dag=dag,
)

# 任务2: 创建质量检查日志表（使用 PythonOperator 直接连接）
def create_quality_table():
    """创建 quality_log 表"""
    try:
        conn = psycopg2.connect(
            host='postgres',
            port=5432,
            database='airflow',
            user='airflow',
            password='airflow'
        )
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS quality_log (
                id SERIAL PRIMARY KEY,
                check_name VARCHAR(100),
                table_name VARCHAR(100),
                check_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status VARCHAR(20),
                expected_value NUMERIC,
                actual_value NUMERIC,
                message TEXT
            )
        """)
        conn.commit()
        cur.close()
        conn.close()
        print("✅ quality_log table created successfully")
    except Exception as e:
        print(f"❌ Failed to create table: {e}")
        raise

create_quality_table_task = PythonOperator(
    task_id='create_quality_table',
    python_callable=create_quality_table,
    dag=dag,
)

# 任务3: 数据质量检查
def run_quality_check_task():
    """运行数据质量检查"""
    result = quality_check.run_quality_check()
    if not result:
        raise Exception("数据质量检查失败")
    return "Quality check passed"

quality_check_task = PythonOperator(
    task_id='data_quality_check',
    python_callable=run_quality_check_task,
    dag=dag,
)

# 任务4: 模拟 Spark ETL 任务（不需要安装 Spark）
def spark_etl_simulate():
    """模拟 Spark ETL 任务 - 从 CSV 聚合数据写入 PostgreSQL"""
    print("=" * 60)
    print("🚀 开始模拟 Spark ETL 任务")
    print("=" * 60)
    
    try:
        # 读取 CSV 数据
        csv_path = '/opt/airflow/data/customer_behavior_dataset.csv'
        df = pd.read_csv(csv_path)
        print(f"📊 读取数据: {len(df)} 行, {len(df.columns)} 列")
        
        # 数据清洗：填充空值
        df = df.fillna('Unknown')
        
        # 聚合统计：按产品偏好统计数量
        result = df.groupby('Product_Preference').size().reset_index(name='count')
        print(f"📈 聚合结果: {len(result)} 个产品类别")
        
        # 连接 PostgreSQL
        conn = psycopg2.connect(
            host='postgres',
            port=5432,
            database='airflow',
            user='airflow',
            password='airflow'
        )
        cur = conn.cursor()
        
        # 创建结果表（如果不存在）
        cur.execute("""
            CREATE TABLE IF NOT EXISTS product_stats (
                id SERIAL PRIMARY KEY,
                product_preference VARCHAR(100),
                count INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 清空旧数据（可选）
        cur.execute("TRUNCATE TABLE product_stats")
        
        # 插入新数据
        for _, row in result.iterrows():
            cur.execute(
                "INSERT INTO product_stats (product_preference, count) VALUES (%s, %s)",
                (row['Product_Preference'], row['count'])
            )
        
        conn.commit()
        cur.close()
        conn.close()
        
        print(f"✅ 模拟 Spark ETL 完成！")
        print(f"\n📊 产品类别统计结果:")
        for _, row in result.iterrows():
            print(f"   - {row['Product_Preference']}: {row['count']} 条")
        print("=" * 60)
        
    except Exception as e:
        print(f"❌ 模拟 Spark ETL 失败: {e}")
        raise

spark_etl_task = PythonOperator(
    task_id='spark_etl',
    python_callable=spark_etl_simulate,
    dag=dag,
)

# 任务5: 检查ETL结果
def check_etl_result():
    """检查ETL是否成功写入数据"""
    conn = psycopg2.connect(
        host='postgres',
        port=5432,
        database='airflow',
        user='airflow',
        password='airflow'
    )
    cur = conn.cursor()
    
    # 检查 product_stats 表是否有数据
    cur.execute("SELECT COUNT(*) FROM product_stats")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    
    if count == 0:
        raise Exception("ETL任务未产生新数据")
    
    print(f"✅ ETL完成，product_stats 表共有 {count} 条记录")

check_etl_task = PythonOperator(
    task_id='check_etl_result',
    python_callable=check_etl_result,
    dag=dag,
)

# 任务6: 清理旧数据
def cleanup_old_data():
    """清理7天前的检查日志"""
    conn = psycopg2.connect(
        host='postgres',
        port=5432,
        database='airflow',
        user='airflow',
        password='airflow'
    )
    cur = conn.cursor()
    cur.execute("DELETE FROM quality_log WHERE check_time < NOW() - INTERVAL '7 days'")
    deleted = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ 清理了 {deleted} 条旧日志")

cleanup_task = PythonOperator(
    task_id='cleanup_old_data',
    python_callable=cleanup_old_data,
    dag=dag,
)

# 任务7: 结束任务
end_task = DummyOperator(
    task_id='end',
    dag=dag,
)

# 定义任务依赖关系
start_task >> create_quality_table_task >> quality_check_task >> spark_etl_task >> check_etl_task >> cleanup_task >> end_task