#!/usr/bin/env python
"""
数据质量检查模块 - Great Expectations风格
"""
import pandas as pd
import psycopg2
from datetime import datetime
import json
import os

# 数据库连接配置
DB_CONFIG = {
    'host': 'postgres',
    'port': 5432,
    'database': 'airflow',
    'user': 'airflow',
    'password': 'airflow'
}

def log_quality_result(check_name, table_name, status, expected_value, actual_value, message):
    """记录质量检查结果到数据库"""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO quality_log 
            (check_name, table_name, status, expected_value, actual_value, message)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (check_name, table_name, status, expected_value, actual_value, message))
        conn.commit()
        cur.close()
        conn.close()
        print(f"📝 日志记录成功: {check_name} - {status}")
    except Exception as e:
        print(f"⚠️ 日志记录失败: {e}")

def check_data_quality(df, table_name):
    """
    执行数据质量检查
    返回: (passed: bool, results: list)
    """
    results = []
    all_passed = True
    
    # 检查1: 空值率检查
    print("🔍 检查1: 空值率...")
    for col in df.columns:
        null_count = df[col].isnull().sum()
        null_rate = null_count / len(df) * 100
        expected = 50.0  # 期望空值率不超过50%
        
        if null_rate > expected:
            all_passed = False
            status = "FAILED"
            message = f"字段 {col} 空值率 {null_rate:.2f}% 超过阈值 {expected}%"
        else:
            status = "PASSED"
            message = f"字段 {col} 空值率 {null_rate:.2f}% 正常"
        
        log_quality_result(
            f"null_rate_{col}", table_name, status, expected, null_rate, message
        )
        results.append({"check": f"null_rate_{col}", "status": status, "message": message})
    
    # 检查2: 数据量变化检查
    print("🔍 检查2: 数据量变化...")
    expected_min_rows = 800  # 期望最少800条
    actual_rows = len(df)
    
    if actual_rows < expected_min_rows:
        all_passed = False
        status = "FAILED"
        message = f"数据量 {actual_rows} 少于预期最小值 {expected_min_rows}"
    else:
        status = "PASSED"
        message = f"数据量 {actual_rows} 正常"
    
    log_quality_result(
        "row_count", table_name, status, expected_min_rows, actual_rows, message
    )
    results.append({"check": "row_count", "status": status, "message": message})
    
    # 检查3: 数值字段异常值检查
    print("🔍 检查3: 数值字段异常值...")
    numeric_columns = ['Age', 'Annual_Income_kUSD', 'Visits_per_Month']
    for col in numeric_columns:
        if col in df.columns:
            # 检查负值
            negative_count = (df[col] < 0).sum() if df[col].dtype in ['int64', 'float64'] else 0
            if negative_count > 0:
                all_passed = False
                status = "FAILED"
                message = f"字段 {col} 存在 {negative_count} 个负值"
            else:
                status = "PASSED"
                message = f"字段 {col} 无负值"
            
            log_quality_result(
                f"negative_check_{col}", table_name, status, 0, negative_count, message
            )
            results.append({"check": f"negative_check_{col}", "status": status, "message": message})
    
    # 检查4: 唯一性检查（CustomerID）
    print("🔍 检查4: CustomerID唯一性...")
    if 'CustomerID' in df.columns:
        duplicate_count = df['CustomerID'].duplicated().sum()
        expected_unique = 1000
        actual_unique = df['CustomerID'].nunique()
        
        if duplicate_count > 0:
            status = "WARNING"
            message = f"CustomerID存在 {duplicate_count} 个重复值"
        else:
            status = "PASSED"
            message = f"CustomerID全部唯一"
        
        log_quality_result(
            "unique_check_CustomerID", table_name, status, expected_unique, actual_unique, message
        )
        results.append({"check": "unique_check_CustomerID", "status": status, "message": message})
    
    return all_passed, results

def run_quality_check():
    """主入口：运行数据质量检查"""
    print("=" * 60)
    print("🚀 开始数据质量检查")
    print("=" * 60)
    
    # 读取数据
    csv_path = "/opt/airflow/data/customer_behavior_dataset.csv"
    
    if not os.path.exists(csv_path):
        print(f"❌ 文件不存在: {csv_path}")
        return False
    
    df = pd.read_csv(csv_path)
    print(f"📊 读取数据完成: {len(df)} 行, {len(df.columns)} 列")
    
    # 执行检查
    passed, results = check_data_quality(df, "customer_behavior_dataset")
    
    # 打印结果摘要
    print("\n" + "=" * 60)
    print("📋 检查结果摘要")
    print("=" * 60)
    for r in results:
        status_icon = "✅" if r["status"] == "PASSED" else "❌" if r["status"] == "FAILED" else "⚠️"
        print(f"{status_icon} {r['check']}: {r['message']}")
    
    print("\n" + "=" * 60)
    if passed:
        print("✅ 所有检查通过！")
    else:
        print("❌ 存在失败项，请检查日志")
    print("=" * 60)
    
    return passed

if __name__ == "__main__":
    run_quality_check()