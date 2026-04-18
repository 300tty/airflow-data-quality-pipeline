-- 创建质量检查日志表
CREATE TABLE IF NOT EXISTS quality_log (
    id SERIAL PRIMARY KEY,
    check_name VARCHAR(100),
    table_name VARCHAR(100),
    check_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20),
    expected_value NUMERIC,
    actual_value NUMERIC,
    message TEXT
);

-- 创建ETL运行日志表
CREATE TABLE IF NOT EXISTS etl_log (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(100),
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(20),
    records_processed INTEGER,
    error_message TEXT
);

-- 创建产品点击统计表（结果表）
CREATE TABLE IF NOT EXISTS product_views (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    product_id INTEGER,
    view_count INTEGER,
    PRIMARY KEY (window_start, product_id)
);