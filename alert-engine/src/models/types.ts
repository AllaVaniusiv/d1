// Core types for the alert evaluation engine

export interface TelemetryData {
  deviceId: string;
  timestamp: Date;
  metrics: Record<string, number>;
  metadata?: Record<string, any>;
}

export interface AlertRule {
  id: string;
  name: string;
  description: string;
  deviceId?: string;
  deviceType?: string;
  metric: string;
  condition: AlertCondition;
  threshold: number;
  severity: AlertSeverity;
  cooldownMinutes: number;
  debounceSeconds: number;
  isActive: boolean;
  createdAt: Date;
  updatedAt: Date;
  metadata?: Record<string, any>;
}

export interface AlertEvent {
  id: string;
  ruleId: string;
  deviceId: string;
  metric: string;
  value: number;
  threshold: number;
  severity: AlertSeverity;
  message: string;
  triggeredAt: Date;
  acknowledgedAt?: Date;
  acknowledgedBy?: string;
  metadata?: Record<string, any>;
}

export interface NotificationChannel {
  id: string;
  type: 'webhook' | 'email' | 'sms' | 'push';
  config: Record<string, any>;
  isActive: boolean;
  retryCount: number;
  lastAttempt?: Date;
}

export interface WebhookConfig {
  url: string;
  method: 'POST' | 'PUT';
  headers?: Record<string, string>;
  timeout: number;
  retryAttempts: number;
  secret?: string;
}

export interface EmailConfig {
  smtpHost: string;
  smtpPort: number;
  username: string;
  password: string;
  from: string;
  to: string[];
  subject: string;
  template: string;
}

export enum AlertCondition {
  GREATER_THAN = 'gt',
  GREATER_THAN_OR_EQUAL = 'gte',
  LESS_THAN = 'lt',
  LESS_THAN_OR_EQUAL = 'lte',
  EQUAL = 'eq',
  NOT_EQUAL = 'ne',
  IN_RANGE = 'in_range',
  OUT_OF_RANGE = 'out_of_range',
  RATE_OF_CHANGE = 'rate_of_change',
  ANOMALY_DETECTION = 'anomaly',
  MISSING_DATA = 'missing_data'
}

export enum AlertSeverity {
  LOW = 'low',
  MEDIUM = 'medium',
  HIGH = 'high',
  CRITICAL = 'critical'
}

export enum RuleType {
  THRESHOLD = 'threshold',
  RANGE = 'range',
  TREND = 'trend',
  ANOMALY = 'anomaly',
  COMPOSITE = 'composite',
  MISSING_DATA = 'missing_data'
}

export interface RuleEvaluationContext {
  rule: AlertRule;
  telemetry: TelemetryData;
  previousTelemetry?: TelemetryData;
  timeWindow: TelemetryData[];
  evaluationTime: Date;
}

export interface EvaluationResult {
  ruleId: string;
  triggered: boolean;
  value: number;
  threshold: number;
  message: string;
  evaluationTime: Date;
  executionTime: number;
}

export interface AlertStatistics {
  totalRules: number;
  activeRules: number;
  totalAlerts: number;
  alertsBySeverity: Record<AlertSeverity, number>;
  alertsByDevice: Record<string, number>;
  averageEvaluationTime: number;
  telemetryPointsProcessed: number;
  notificationsSent: number;
  notificationsFailed: number;
}

export interface SystemMetrics {
  timestamp: Date;
  cpuUsage: number;
  memoryUsage: number;
  activeConnections: number;
  queueSize: number;
  processingRate: number;
  errorRate: number;
}

// Database entity types
export interface Device {
  id: string;
  deviceId: string;
  name: string;
  type: string;
  location: string;
  status: 'online' | 'offline' | 'maintenance';
  lastSeen: Date;
  metadata: Record<string, any>;
  createdAt: Date;
  updatedAt: Date;
}

export interface MetricDefinition {
  name: string;
  unit: string;
  dataType: 'number' | 'string' | 'boolean';
  minValue?: number;
  maxValue?: number;
  description: string;
}

// API request/response types
export interface CreateRuleRequest {
  name: string;
  description: string;
  deviceId?: string;
  deviceType?: string;
  metric: string;
  condition: AlertCondition;
  threshold: number;
  severity: AlertSeverity;
  cooldownMinutes: number;
  debounceSeconds: number;
  metadata?: Record<string, any>;
}

export interface UpdateRuleRequest {
  name?: string;
  description?: string;
  isActive?: boolean;
  threshold?: number;
  cooldownMinutes?: number;
  debounceSeconds?: number;
  metadata?: Record<string, any>;
}

export interface TelemetryQuery {
  deviceIds?: string[];
  deviceTypes?: string[];
  metrics?: string[];
  startTime?: Date;
  endTime?: Date;
  limit?: number;
  offset?: number;
}

export interface AlertQuery {
  ruleIds?: string[];
  deviceIds?: string[];
  severities?: AlertSeverity[];
  acknowledged?: boolean;
  startTime?: Date;
  endTime?: Date;
  limit?: number;
  offset?: number;
}

export interface PaginationParams {
  page: number;
  limit: number;
  sortBy?: string;
  sortOrder?: 'asc' | 'desc';
}

export interface PaginatedResponse<T> {
  data: T[];
  total: number;
  page: number;
  limit: number;
  totalPages: number;
}

// WebSocket message types
export interface WebSocketMessage {
  type: 'telemetry' | 'alert' | 'metrics' | 'system_status';
  data: any;
  timestamp: Date;
}

export interface TelemetryWebSocketMessage extends WebSocketMessage {
  type: 'telemetry';
  data: TelemetryData;
}

export interface AlertWebSocketMessage extends WebSocketMessage {
  type: 'alert';
  data: AlertEvent;
}

export interface MetricsWebSocketMessage extends WebSocketMessage {
  type: 'metrics';
  data: AlertStatistics;
}

// Configuration types
export interface EngineConfig {
  server: {
    port: number;
    workers: number;
    host: string;
  };
  redis: {
    host: string;
    port: number;
    db: number;
    password?: string;
  };
  postgres: {
    host: string;
    port: number;
    database: string;
    username: string;
    password: string;
    max: number;
  };
  evaluation: {
    batchSize: number;
    debounceWindow: number;
    maxConcurrentRules: number;
    evaluationTimeout: number;
  };
  notifications: {
    webhook: {
      timeout: number;
      retryAttempts: number;
    };
    email: {
      smtpHost: string;
      smtpPort: number;
      username: string;
      password: string;
      from: string;
    };
  };
  monitoring: {
    metricsInterval: number;
    healthCheckInterval: number;
  };
}

// Error types
export class AlertEngineError extends Error {
  constructor(
    message: string,
    public code: string,
    public statusCode: number = 500
  ) {
    super(message);
    this.name = 'AlertEngineError';
  }
}

export class RuleValidationError extends AlertEngineError {
  constructor(message: string, public field: string) {
    super(message);
    this.name = 'RuleValidationError';
    this.code = 'VALIDATION_ERROR';
  }
}

export class NotificationError extends AlertEngineError {
  constructor(message: string, public channel: string) {
    super(message);
    this.name = 'NotificationError';
    this.code = 'NOTIFICATION_ERROR';
  }
}

export class DatabaseError extends AlertEngineError {
  constructor(message: string, public query?: string) {
    super(message);
    this.name = 'DatabaseError';
    this.code = 'DATABASE_ERROR';
  }
}
