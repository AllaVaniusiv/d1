-- IoT Alert Engine Database Schema
-- PostgreSQL 13+ compatible

-- Enable necessary extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

-- ========================================
-- DEVICES TABLE
-- ========================================
-- Stores device information and metadata
CREATE TABLE IF NOT EXISTS devices (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    device_id VARCHAR(255) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    device_type VARCHAR(100) NOT NULL,
    location VARCHAR(255),
    status VARCHAR(50) NOT NULL CHECK (status IN ('online', 'offline', 'maintenance')),
    last_seen TIMESTAMP WITH TIME ZONE NOT NULL,
    metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for devices
CREATE INDEX IF NOT EXISTS idx_devices_device_id ON devices(device_id);
CREATE INDEX IF NOT EXISTS idx_devices_status ON devices(status);
CREATE INDEX IF NOT EXISTS idx_devices_type ON devices(device_type);
CREATE INDEX IF NOT EXISTS idx_devices_last_seen ON devices(last_seen);

-- ========================================
-- ALERT RULES TABLE
-- ========================================
-- Stores alert rule definitions
CREATE TABLE IF NOT EXISTS alert_rules (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    description TEXT,
    device_id UUID REFERENCES devices(id) ON DELETE CASCADE,
    device_type VARCHAR(100),
    metric VARCHAR(100) NOT NULL,
    condition VARCHAR(50) NOT NULL CHECK (condition IN (
        'gt', 'gte', 'lt', 'lte', 'eq', 'ne', 'in_range', 'out_of_range',
        'rate_of_change', 'anomaly', 'missing_data'
    )),
    threshold DECIMAL(10, 4) NOT NULL,
    severity VARCHAR(20) NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    cooldown_minutes INTEGER NOT NULL DEFAULT 5,
    debounce_seconds INTEGER NOT NULL DEFAULT 30,
    is_active BOOLEAN NOT NULL DEFAULT true,
    metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for alert_rules
CREATE INDEX IF NOT EXISTS idx_alert_rules_device_id ON alert_rules(device_id);
CREATE INDEX IF NOT EXISTS idx_alert_rules_metric ON alert_rules(metric);
CREATE INDEX IF NOT EXISTS idx_alert_rules_is_active ON alert_rules(is_active);
CREATE INDEX IF NOT EXISTS idx_alert_rules_severity ON alert_rules(severity);
CREATE INDEX IF NOT EXISTS idx_alert_rules_device_type ON alert_rules(device_type);

-- ========================================
-- ALERT EVENTS TABLE
-- ========================================
-- Stores triggered alert events
CREATE TABLE IF NOT EXISTS alert_events (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    rule_id UUID NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
    device_id UUID NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
    metric VARCHAR(100) NOT NULL,
    value DECIMAL(10, 4) NOT NULL,
    threshold DECIMAL(10, 4) NOT NULL,
    severity VARCHAR(20) NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    message TEXT NOT NULL,
    triggered_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    acknowledged_at TIMESTAMP WITH TIME ZONE,
    acknowledged_by VARCHAR(255),
    metadata JSONB
);

-- Indexes for alert_events
CREATE INDEX IF NOT EXISTS idx_alert_events_rule_id ON alert_events(rule_id);
CREATE INDEX IF NOT EXISTS idx_alert_events_device_id ON alert_events(device_id);
CREATE INDEX IF NOT EXISTS idx_alert_events_triggered_at ON alert_events(triggered_at);
CREATE INDEX IF NOT EXISTS idx_alert_events_severity ON alert_events(severity);
CREATE INDEX IF NOT EXISTS idx_alert_events_acknowledged ON alert_events(acknowledged_at) WHERE acknowledged_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_alert_events_metric ON alert_events(metric);

-- ========================================
-- NOTIFICATION CHANNELS TABLE
-- ========================================
-- Stores notification channel configurations
CREATE TABLE IF NOT EXISTS notification_channels (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    type VARCHAR(50) NOT NULL CHECK (type IN ('webhook', 'email', 'sms', 'push')),
    name VARCHAR(255) NOT NULL,
    config JSONB NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    retry_count INTEGER DEFAULT 0,
    last_attempt TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for notification_channels
CREATE INDEX IF NOT EXISTS idx_notification_channels_type ON notification_channels(type);
CREATE INDEX IF NOT EXISTS idx_notification_channels_is_active ON notification_channels(is_active);

-- ========================================
-- METRIC DEFINITIONS TABLE
-- ========================================
-- Stores metric definitions and metadata
CREATE TABLE IF NOT EXISTS metric_definitions (
    name VARCHAR(100) PRIMARY KEY,
    unit VARCHAR(50) NOT NULL,
    data_type VARCHAR(20) NOT NULL CHECK (data_type IN ('number', 'string', 'boolean')),
    min_value DECIMAL(10, 4),
    max_value DECIMAL(10, 4),
    description TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- ========================================
-- TELEMETRY DATA TABLE
-- ========================================
-- Stores raw telemetry data (time-series partitioned)
-- Note: For high-volume telemetry, consider using TimescaleDB or similar
CREATE TABLE IF NOT EXISTS telemetry_data (
    id BIGSERIAL PRIMARY KEY,
    device_id UUID NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
    metric VARCHAR(100) NOT NULL,
    value DECIMAL(10, 4) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
) PARTITION BY RANGE (timestamp);

-- Indexes for telemetry_data
CREATE INDEX IF NOT EXISTS idx_telemetry_device_id ON telemetry_data(device_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_metric ON telemetry_data(metric, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_timestamp ON telemetry_data(timestamp DESC);

-- ========================================
-- ALERT RULE EXECUTION LOG
-- ========================================
-- Logs rule execution for debugging and auditing
CREATE TABLE IF NOT EXISTS rule_execution_log (
    id BIGSERIAL PRIMARY KEY,
    rule_id UUID NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
    device_id UUID NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
    metric VARCHAR(100) NOT NULL,
    value DECIMAL(10, 4) NOT NULL,
    threshold DECIMAL(10, 4) NOT NULL,
    triggered BOOLEAN NOT NULL,
    execution_time_ms INTEGER NOT NULL,
    error_message TEXT,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for rule_execution_log
CREATE INDEX IF NOT EXISTS idx_rule_execution_log_rule_id ON rule_execution_log(rule_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_rule_execution_log_device_id ON rule_execution_log(device_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_rule_execution_log_timestamp ON rule_execution_log(timestamp DESC);

-- ========================================
-- NOTIFICATION LOG
-- ========================================
-- Logs notification attempts and results
CREATE TABLE IF NOT EXISTS notification_log (
    id BIGSERIAL PRIMARY KEY,
    alert_event_id UUID NOT NULL REFERENCES alert_events(id) ON DELETE CASCADE,
    channel_id UUID NOT NULL REFERENCES notification_channels(id) ON DELETE CASCADE,
    status VARCHAR(50) NOT NULL CHECK (status IN ('pending', 'sent', 'failed', 'retry')),
    response_code INTEGER,
    response_message TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 1,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for notification_log
CREATE INDEX IF NOT EXISTS idx_notification_log_alert_event_id ON notification_log(alert_event_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_notification_log_status ON notification_log(status, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_notification_log_channel_id ON notification_log(channel_id, timestamp DESC);

-- ========================================
-- SYSTEM METRICS TABLE
-- ========================================
-- Stores system performance metrics
CREATE TABLE IF NOT EXISTS system_metrics (
    id BIGSERIAL PRIMARY KEY,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    cpu_usage DECIMAL(5, 2),
    memory_usage DECIMAL(5, 2),
    active_connections INTEGER,
    queue_size INTEGER,
    processing_rate DECIMAL(10, 2),
    error_rate DECIMAL(5, 2),
    custom_metrics JSONB
);

-- Indexes for system_metrics
CREATE INDEX IF NOT EXISTS idx_system_metrics_timestamp ON system_metrics(timestamp DESC);

-- ========================================
-- VIEWS FOR COMMON QUERIES
-- ========================================

-- Active alert rules with device information
CREATE OR REPLACE VIEW active_alert_rules AS
SELECT 
    ar.*,
    d.device_id,
    d.name as device_name,
    d.device_type,
    d.location,
    d.status as device_status
FROM alert_rules ar
LEFT JOIN devices d ON ar.device_id = d.id
WHERE ar.is_active = true;

-- Recent alert events with device and rule information
CREATE OR REPLACE VIEW recent_alerts AS
SELECT 
    ae.*,
    ar.name as rule_name,
    ar.severity as rule_severity,
    d.device_id,
    d.name as device_name,
    d.location as device_location
FROM alert_events ae
JOIN alert_rules ar ON ae.rule_id = ar.id
LEFT JOIN devices d ON ae.device_id = d.id
ORDER BY ae.triggered_at DESC
LIMIT 1000;

-- Device statistics
CREATE OR REPLACE VIEW device_statistics AS
SELECT 
    d.id,
    d.device_id,
    d.name,
    d.device_type,
    d.location,
    d.status,
    d.last_seen,
    COUNT(ae.id) as total_alerts,
    COUNT(CASE WHEN ae.severity = 'critical' THEN 1 END) as critical_alerts,
    COUNT(CASE WHEN ae.severity = 'high' THEN 1 END) as high_alerts,
    COUNT(CASE WHEN ae.severity = 'medium' THEN 1 END) as medium_alerts,
    COUNT(CASE WHEN ae.severity = 'low' THEN 1 END) as low_alerts,
    MAX(ae.triggered_at) as last_alert_at
FROM devices d
LEFT JOIN alert_events ae ON d.id = ae.device_id
GROUP BY d.id, d.device_id, d.name, d.device_type, d.location, d.status, d.last_seen;

-- Alert statistics by severity
CREATE OR REPLACE VIEW alert_statistics AS
SELECT 
    severity,
    COUNT(*) as count,
    COUNT(CASE WHEN acknowledged_at IS NULL THEN 1 END) as unacknowledged,
    COUNT(CASE WHEN acknowledged_at IS NOT NULL THEN 1 END) as acknowledged
FROM alert_events
GROUP BY severity;

-- ========================================
-- TRIGGERS FOR AUTOMATION
-- ========================================

-- Update device last_seen when telemetry is received
CREATE OR REPLACE FUNCTION update_device_last_seen()
RETURNS TRIGGER AS $$
BEGIN
    UPDATE devices 
    SET last_seen = NEW.timestamp,
        updated_at = CURRENT_TIMESTAMP
    WHERE device_id = NEW.device_id;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create trigger for automatic last_seen updates
CREATE OR REPLACE TRIGGER trigger_update_device_last_seen
    AFTER INSERT ON telemetry_data
    FOR EACH ROW
    EXECUTE FUNCTION update_device_last_seen();

-- ========================================
-- PARTITIONING FOR TIME-SERIES DATA
-- ========================================

-- Function to create monthly partitions for telemetry data
CREATE OR REPLACE FUNCTION create_monthly_partitions(start_date DATE, end_date DATE)
RETURNS void AS $$
DECLARE
    current_date DATE;
BEGIN
    current_date := start_date;
    WHILE current_date <= end_date LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS telemetry_data_%s PARTITION OF telemetry_data FOR VALUES FROM (%s) TO (%s)', 
                     TO_CHAR(current_date, 'YYYY_MM'), 
                     TO_CHAR(current_date, 'YYYY-MM-01'), 
                     TO_CHAR(current_date + INTERVAL '1 month', 'YYYY-MM-01'));
        current_date := current_date + INTERVAL '1 month';
    END LOOP;
END;
$$ LANGUAGE plpgsql;

-- ========================================
-- SAMPLE DATA (for development)
-- ========================================

-- Insert sample devices
INSERT INTO devices (device_id, name, device_type, location, status, last_seen, metadata) VALUES
('TEMP_001', 'Temperature Sensor 1', 'temperature', 'Server Room 1', 'online', CURRENT_TIMESTAMP, '{"model": "DHT22", "firmware": "1.0.0"}'),
('TEMP_002', 'Temperature Sensor 2', 'temperature', 'Server Room 2', 'online', CURRENT_TIMESTAMP, '{"model": "DHT22", "firmware": "1.0.0"}'),
('HUMID_001', 'Humidity Sensor 1', 'humidity', 'Server Room 1', 'online', CURRENT_TIMESTAMP, '{"model": "DHT22", "firmware": "1.0.0"}'),
('PRESS_001', 'Pressure Sensor 1', 'pressure', 'Server Room 1', 'online', CURRENT_TIMESTAMP, '{"model": "BMP280", "firmware": "1.0.0"}');

-- Insert sample metric definitions
INSERT INTO metric_definitions (name, unit, data_type, min_value, max_value, description) VALUES
('temperature', '°C', 'number', -40, 85, 'Temperature reading in Celsius'),
('humidity', '%', 'number', 0, 100, 'Relative humidity percentage'),
('pressure', 'hPa', 'number', 300, 1100, 'Atmospheric pressure in hectopascals'),
('voltage', 'V', 'number', 0, 5, 'Battery voltage'),
('signal_strength', 'dBm', 'number', -100, 0, 'Signal strength in dBm');

-- Insert sample alert rules
INSERT INTO alert_rules (name, description, device_id, metric, condition, threshold, severity, cooldown_minutes, debounce_seconds) VALUES
('High Temperature Alert', 'Trigger when temperature exceeds 35°C', (SELECT id FROM devices WHERE device_id = 'TEMP_001'), 'temperature', 'gt', 35.0, 'high', 10, 60),
('Low Battery Alert', 'Trigger when battery drops below 3.2V', (SELECT id FROM devices WHERE device_id = 'TEMP_001'), 'voltage', 'lt', 3.2, 'medium', 30, 120),
('High Humidity Alert', 'Trigger when humidity exceeds 80%', (SELECT id FROM devices WHERE device_id = 'HUMID_001'), 'humidity', 'gt', 80.0, 'medium', 15, 60),
('Missing Data Alert', 'Trigger when no data received for 5 minutes', NULL, 'missing_data', 'NULL', 'low', 5, 300);

-- ========================================
-- CLEANUP FUNCTIONS
-- ========================================

-- Function to clean up old telemetry data (older than 1 year)
CREATE OR REPLACE FUNCTION cleanup_old_telemetry()
RETURNS INTEGER AS $$
DECLARE
    deleted_count INTEGER;
BEGIN
    DELETE FROM telemetry_data 
    WHERE timestamp < CURRENT_DATE - INTERVAL '1 year';
    GET DIAGNOSTICS = ROW_COUNT;
    deleted_count := GET DIAGNOSTICS;
    
    -- Log the cleanup
    INSERT INTO system_metrics (timestamp, custom_metrics) 
    VALUES (CURRENT_TIMESTAMP, jsonb_build_object('deleted_records', deleted_count));
    
    RETURN deleted_count;
END;
$$ LANGUAGE plpgsql;

-- Function to clean up old alert events (older than 6 months)
CREATE OR REPLACE FUNCTION cleanup_old_alerts()
RETURNS INTEGER AS $$
DECLARE
    deleted_count INTEGER;
BEGIN
    DELETE FROM alert_events 
    WHERE triggered_at < CURRENT_DATE - INTERVAL '6 months';
    GET DIAGNOSTICS = ROW_COUNT;
    deleted_count := GET DIAGNOSTICS;
    
    -- Log the cleanup
    INSERT INTO system_metrics (timestamp, custom_metrics) 
    VALUES (CURRENT_TIMESTAMP, jsonb_build_object('deleted_alerts', deleted_count));
    
    RETURN deleted_count;
END;
$$ LANGUAGE plpgsql;

-- ========================================
-- PERFORMANCE OPTIMIZATIONS
-- ========================================

-- Create materialized view for fast alert rule lookups
CREATE MATERIALIZED VIEW alert_rules_materialized AS
SELECT 
    ar.id,
    ar.name,
    ar.description,
    ar.device_id,
    ar.metric,
    ar.condition,
    ar.threshold,
    ar.severity,
    ar.cooldown_minutes,
    ar.debounce_seconds,
    ar.is_active,
    ar.metadata,
    d.device_id as device_identifier,
    d.name as device_name,
    d.device_type,
    d.location,
    d.status as device_status
FROM alert_rules ar
LEFT JOIN devices d ON ar.device_id = d.id;

-- Create index on materialized view for faster queries
CREATE INDEX IF NOT EXISTS idx_alert_rules_materialized_device_id ON alert_rules_materialized(device_identifier);
CREATE INDEX IF NOT EXISTS idx_alert_rules_materialized_metric ON alert_rules_materialized(metric);
CREATE INDEX IF NOT EXISTS idx_alert_rules_materialized_active ON alert_rules_materialized(is_active);

-- Create unlogged table for high-volume telemetry (if using PostgreSQL 14+)
-- Note: Uncomment if using PostgreSQL 14+ and need maximum performance
-- CREATE UNLOGGED TABLE telemetry_data_unlogged (LIKE telemetry_data INCLUDING ALL);

-- ========================================
-- COMMENTS
-- ========================================

-- This schema is designed for:
-- 1. High-performance telemetry ingestion
-- 2. Real-time rule evaluation
-- 3. Scalable alert management
-- 4. Comprehensive audit logging
-- 5. Efficient time-series data handling

-- Performance considerations:
-- - Use partitioning for telemetry_data table
-- - Materialized views for frequently accessed data
-- - Appropriate indexing strategy
-- - Consider TimescaleDB for very high volume

-- Scalability recommendations:
-- - Implement connection pooling
-- - Use read replicas for reporting queries
-- - Consider sharding by device_id for very large deployments
-- - Implement data retention policies
