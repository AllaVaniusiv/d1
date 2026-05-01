import { EventEmitter } from 'events';
import { Redis } from 'ioredis';
import { performance } from 'perf_hooks';
import { 
  TelemetryData, 
  AlertEvent, 
  EvaluationResult,
  AlertEngineError
} from '../models/types';
import { redisClient, redisStreams } from '../config/database';

interface IngestionMetrics {
  totalProcessed: number;
  totalErrors: number;
  processingRate: number;
  averageLatency: number;
  queueSize: number;
  lastProcessed: Date;
}

interface TelemetryBatch {
  id: string;
  data: TelemetryData[];
  timestamp: Date;
  size: number;
}

export class IngestionService extends EventEmitter {
  private redis: Redis;
  private isProcessing = false;
  private batchSize = 100;
  private batchTimeout = 1000; // 1 second
  private currentBatch: TelemetryBatch | null = null;
  private batchTimer: NodeJS.Timeout | null = null;
  private metrics: IngestionMetrics;
  private consumerGroup: string;
  private consumerName: string;

  constructor(redis: Redis) {
    super();
    this.redis = redis;
    this.consumerGroup = redisStreams.consumerGroup;
    this.consumerName = `consumer-${process.pid}-${Date.now()}`;
    this.metrics = {
      totalProcessed: 0,
      totalErrors: 0,
      processingRate: 0,
      averageLatency: 0,
      queueSize: 0,
      lastProcessed: new Date(),
    };
  }

  async start(): Promise<void> {
    try {
      console.log('Starting telemetry ingestion service...');
      
      // Create consumer group if it doesn't exist
      await this.createConsumerGroup();
      
      // Start processing loop
      this.startProcessingLoop();
      
      // Start metrics collection
      this.startMetricsCollection();
      
      console.log('Telemetry ingestion service started successfully');
      this.emit('started');
    } catch (error) {
      console.error('Failed to start ingestion service:', error);
      this.emit('error', error);
      throw new AlertEngineError('Failed to start ingestion service', 'INGESTION_START_ERROR');
    }
  }

  private async createConsumerGroup(): Promise<void> {
    try {
      await this.redis.xgroup('CREATE', redisStreams.telemetryStream, this.consumerGroup, '0', 'MKSTREAM');
      console.log(`Created consumer group: ${this.consumerGroup}`);
    } catch (error: any) {
      if (error.code !== 'BUSYGROUP') {
        throw error;
      }
      console.log(`Consumer group ${this.consumerGroup} already exists`);
    }
  }

  private async startProcessingLoop(): Promise<void> {
    this.isProcessing = true;
    
    while (this.isProcessing) {
      try {
        await this.processTelemetryBatch();
      } catch (error) {
        console.error('Error in processing loop:', error);
        this.metrics.totalErrors++;
        
        // Wait before retrying
        await new Promise(resolve => setTimeout(resolve, 1000));
      }
    }
  }

  private async processTelemetryBatch(): Promise<void> {
    const startTime = performance.now();
    
    try {
      // Read messages from Redis stream
      const messages = await this.redis.xreadgroup(
        'GROUP', this.consumerGroup, this.consumerName,
        'COUNT', this.batchSize,
        'BLOCK', 1000,
        'STREAMS', redisStreams.telemetryStream, '>'
      );

      if (!messages || messages.length === 0) {
        return;
      }

      const [, streamMessages] = messages[0];
      const telemetryData: TelemetryData[] = [];

      // Parse messages
      for (const [id, fields] of streamMessages) {
        try {
          const telemetry = this.parseTelemetryMessage(id, fields);
          telemetryData.push(telemetry);
        } catch (error) {
          console.error(`Failed to parse telemetry message ${id}:`, error);
          this.metrics.totalErrors++;
        }
      }

      if (telemetryData.length === 0) {
        return;
      }

      // Process telemetry data
      await this.processTelemetryData(telemetryData);

      // Acknowledge processed messages
      const messageIds = streamMessages.map(([id]) => id);
      await this.redis.xack(redisStreams.telemetryStream, this.consumerGroup, ...messageIds);

      // Update metrics
      const endTime = performance.now();
      const processingTime = endTime - startTime;
      
      this.metrics.totalProcessed += telemetryData.length;
      this.metrics.lastProcessed = new Date();
      this.metrics.averageLatency = (this.metrics.averageLatency + processingTime) / 2;
      
      this.emit('batchProcessed', {
        size: telemetryData.length,
        processingTime,
        messages: messageIds,
      });

    } catch (error) {
      console.error('Error processing telemetry batch:', error);
      this.metrics.totalErrors++;
      this.emit('error', error);
    }
  }

  private parseTelemetryMessage(id: string, fields: string[]): TelemetryData {
    const data: Record<string, any> = {};
    
    // Parse field pairs
    for (let i = 0; i < fields.length; i += 2) {
      const key = fields[i];
      const value = fields[i + 1];
      
      if (key === 'metrics') {
        try {
          data[key] = JSON.parse(value);
        } catch {
          data[key] = {};
        }
      } else if (key === 'timestamp') {
        data[key] = new Date(value);
      } else {
        data[key] = value;
      }
    }

    // Validate required fields
    if (!data.deviceId || !data.timestamp || !data.metrics) {
      throw new Error('Invalid telemetry message: missing required fields');
    }

    return {
      deviceId: data.deviceId,
      timestamp: data.timestamp,
      metrics: data.metrics,
      metadata: data.metadata || {},
    };
  }

  private async processTelemetryData(telemetryData: TelemetryData[]): Promise<void> {
    try {
      // Store telemetry data in database
      await this.storeTelemetryData(telemetryData);
      
      // Trigger alert evaluation
      this.emit('telemetryReceived', telemetryData);
      
      // Update device status
      await this.updateDeviceStatus(telemetryData);
      
    } catch (error) {
      console.error('Error processing telemetry data:', error);
      throw error;
    }
  }

  private async storeTelemetryData(telemetryData: TelemetryData[]): Promise<void> {
    const values = telemetryData.map(data => {
      const deviceId = await this.getDeviceId(data.deviceId);
      const values: string[] = [];
      
      // Store each metric as a separate row
      for (const [metric, value] of Object.entries(data.metrics)) {
        values.push(`(${deviceId}, '${metric}', ${value}, '${data.timestamp.toISOString()}', '${JSON.stringify(data.metadata || {})}')`);
      }
      
      return values.join(',');
    }).join(',');

    const query = `
      INSERT INTO telemetry_data (device_id, metric, value, timestamp, metadata)
      VALUES ${values}
      ON CONFLICT DO NOTHING
    `;

    // This would typically use a database client
    await fetch('/api/telemetry/batch', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ telemetryData }),
    });
  }

  private async getDeviceId(deviceIdentifier: string): Promise<string> {
    try {
      const response = await fetch(`/api/devices/by-id/${deviceIdentifier}`);
      if (!response.ok) {
        throw new Error(`Device not found: ${deviceIdentifier}`);
      }
      const device = await response.json();
      return device.id;
    } catch (error) {
      console.error(`Failed to get device ID for ${deviceIdentifier}:`, error);
      throw error;
    }
  }

  private async updateDeviceStatus(telemetryData: TelemetryData[]): Promise<void> {
    const deviceIds = [...new Set(telemetryData.map(d => d.deviceId))];
    
    for (const deviceId of deviceIds) {
      try {
        await fetch(`/api/devices/${deviceId}/heartbeat`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ timestamp: new Date() }),
        });
      } catch (error) {
        console.error(`Failed to update device status for ${deviceId}:`, error);
      }
    }
  }

  private startMetricsCollection(): void {
    setInterval(() => {
      this.updateMetrics();
    }, 5000); // Update metrics every 5 seconds
  }

  private async updateMetrics(): Promise<void> {
    try {
      // Get queue size
      const info = await this.redis.xinfo('STREAM', redisStreams.telemetryStream);
      this.metrics.queueSize = parseInt(info.lengths) || 0;
      
      // Calculate processing rate
      const now = new Date();
      const timeDiff = (now.getTime() - this.metrics.lastProcessed.getTime()) / 1000;
      if (timeDiff > 0) {
        this.metrics.processingRate = this.metrics.totalProcessed / timeDiff;
      }
      
      this.emit('metricsUpdated', this.metrics);
      
    } catch (error) {
      console.error('Error updating metrics:', error);
    }
  }

  async ingestTelemetry(telemetryData: TelemetryData[]): Promise<void> {
    try {
      const messages = telemetryData.map(data => {
        const fields = [
          'deviceId', data.deviceId,
          'timestamp', data.timestamp.toISOString(),
          'metrics', JSON.stringify(data.metrics),
          'metadata', JSON.stringify(data.metadata || {}),
        ];
        
        return ['*', ...fields];
      });

      // Add to Redis stream
      await this.redis.xadd(redisStreams.telemetryStream, '*', ...messages.flat());
      
      this.emit('telemetryIngested', telemetryData);
      
    } catch (error) {
      console.error('Failed to ingest telemetry:', error);
      throw new AlertEngineError('Failed to ingest telemetry', 'INGESTION_ERROR');
    }
  }

  async getMetrics(): Promise<IngestionMetrics> {
    return { ...this.metrics };
  }

  async getQueueInfo(): Promise<{
    length: number;
    groups: string[];
    consumers: string[];
  }> {
    try {
      const info = await this.redis.xinfo('STREAM', redisStreams.telemetryStream);
      const groups = await this.redis.xinfo('GROUPS', redisStreams.telemetryStream);
      
      return {
        length: parseInt(info.lengths) || 0,
        groups: groups.map((g: any) => g.name),
        consumers: groups.length > 0 ? groups[0].consumers?.map((c: any) => c.name) || [] : [],
      };
    } catch (error) {
      console.error('Failed to get queue info:', error);
      return {
        length: 0,
        groups: [],
        consumers: [],
      };
    }
  }

  async resetMetrics(): Promise<void> {
    this.metrics = {
      totalProcessed: 0,
      totalErrors: 0,
      processingRate: 0,
      averageLatency: 0,
      queueSize: 0,
      lastProcessed: new Date(),
    };
    
    this.emit('metricsReset', this.metrics);
  }

  async pause(): Promise<void> {
    this.isProcessing = false;
    this.emit('paused');
  }

  async resume(): Promise<void> {
    if (!this.isProcessing) {
      this.isProcessing = true;
      this.startProcessingLoop();
      this.emit('resumed');
    }
  }

  async shutdown(): Promise<void> {
    console.log('Shutting down telemetry ingestion service...');
    
    this.isProcessing = false;
    
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }
    
    // Leave consumer group
    try {
      await this.redis.xgroup('DELCONSUMER', redisStreams.telemetryStream, this.consumerGroup, this.consumerName);
    } catch (error) {
      console.error('Error leaving consumer group:', error);
    }
    
    this.removeAllListeners();
    this.emit('shutdown');
    
    console.log('Telemetry ingestion service shutdown complete');
  }

  // Health check
  async healthCheck(): Promise<{ status: string; details: any }> {
    try {
      const redisHealth = await this.redis.ping();
      const queueInfo = await this.getQueueInfo();
      const metrics = await this.getMetrics();
      
      const status = redisHealth ? 'healthy' : 'unhealthy';
      
      return {
        status,
        details: {
          redis: redisHealth ? 'connected' : 'disconnected',
          queue: queueInfo,
          metrics,
          isProcessing: this.isProcessing,
        },
      };
    } catch (error) {
      return {
        status: 'error',
        details: { error: error.message },
      };
    }
  }

  // Configuration methods
  setBatchSize(size: number): void {
    this.batchSize = Math.max(1, Math.min(1000, size));
    console.log(`Batch size set to ${this.batchSize}`);
  }

  setBatchTimeout(timeout: number): void {
    this.batchTimeout = Math.max(100, Math.min(10000, timeout));
    console.log(`Batch timeout set to ${this.batchTimeout}ms`);
  }

  getConfiguration(): {
    batchSize: number;
    batchTimeout: number;
    consumerGroup: string;
    consumerName: string;
    isProcessing: boolean;
  } {
    return {
      batchSize: this.batchSize,
      batchTimeout: this.batchTimeout,
      consumerGroup: this.consumerGroup,
      consumerName: this.consumerName,
      isProcessing: this.isProcessing,
    };
  }
}
