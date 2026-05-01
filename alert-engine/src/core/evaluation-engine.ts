import { EventEmitter } from 'events';
import { Worker } from 'worker_threads';
import { performance } from 'perf_hooks';
import { 
  TelemetryData, 
  AlertRule, 
  AlertCondition, 
  AlertSeverity, 
  RuleEvaluationContext, 
  EvaluationResult,
  AlertEngineError
} from '../models/types';
import { redisClient } from '../config/database';
import { checkDbHealth } from '../config/database';

interface RuleEvaluationCache {
  [ruleId: string]: {
    rule: AlertRule;
    lastEvaluation: Date;
    evaluationCount: number;
    cooldownUntil: Date;
  };
}

interface DebounceState {
  [ruleId: string]: {
    lastTrigger: Date;
    pendingCount: number;
    windowStart: Date;
  };
}

interface WorkerMessage {
  type: 'evaluate_rule';
  data: {
    rule: AlertRule;
    context: RuleEvaluationContext;
  };
}

interface WorkerResponse {
  type: 'evaluation_result';
  data: EvaluationResult;
  error?: string;
}

export class EvaluationEngine extends EventEmitter {
  private ruleCache: Map<string, AlertRule> = new Map();
  private evaluationCache: RuleEvaluationCache = {};
  private debounceState: DebounceState = {};
  private workerPool: Worker[];
  private maxWorkers: number;
  private evaluationQueue: Array<{
    rule: AlertRule;
    context: RuleEvaluationContext;
    resolve: (result: EvaluationResult) => void;
    reject: (error: Error) => void;
  }> = [];
  private isShuttingDown = false;

  constructor(maxWorkers: number = 4) {
    super();
    this.maxWorkers = maxWorkers;
    this.workerPool = [];
    this.initializeWorkers();
  }

  private initializeWorkers(): void {
    for (let i = 0; i < this.maxWorkers; i++) {
      const worker = new Worker('./rule-worker.js', {
        resourceLimits: {
          maxOldGenerationSizeMb: 128,
          maxYoungGenerationSizeMb: 64,
        },
      });
      
      worker.on('message', this.handleWorkerMessage.bind(this));
      worker.on('error', this.handleWorkerError.bind(this));
      
      this.workerPool.push(worker);
    }
  }

  private handleWorkerMessage(message: WorkerResponse): void {
    if (message.type === 'evaluation_result') {
      const { resolve } = this.evaluationQueue.shift();
      if (resolve) {
        if (message.error) {
          resolve(new Error(message.error));
        } else {
          resolve(message.data);
        }
      }
    }
  }

  private handleWorkerError(error: Error): void {
    console.error('Worker error:', error);
    this.emit('error', error);
  }

  async loadRules(): Promise<void> {
    try {
      // Load rules from database
      const query = `
        SELECT ar.*, d.device_id, d.name as device_name, d.device_type
        FROM alert_rules ar
        LEFT JOIN devices d ON ar.device_id = d.id
        WHERE ar.is_active = true
      `;
      
      const result = await fetch('/api/rules', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ query }),
      });
      
      if (!result.ok) {
        throw new AlertEngineError('Failed to load rules', 'LOAD_RULES_ERROR');
      }
      
      const rules = await result.json();
      
      // Update cache
      this.ruleCache.clear();
      rules.forEach((rule: AlertRule) => {
        this.ruleCache.set(rule.id, rule);
      });
      
      this.emit('rulesLoaded', rules);
      console.log(`Loaded ${rules.length} active rules`);
    } catch (error) {
      console.error('Failed to load rules:', error);
      throw new AlertEngineError('Failed to load rules', 'LOAD_RULES_ERROR');
    }
  }

  async evaluateTelemetry(telemetryData: TelemetryData[]): Promise<EvaluationResult[]> {
    if (this.isShuttingDown) {
      return [];
    }

    const startTime = performance.now();
    const results: EvaluationResult[] = [];

    try {
      // Get active rules from cache
      const activeRules = Array.from(this.ruleCache.values());
      
      // Group telemetry by device for efficient processing
      const telemetryByDevice = telemetryData.reduce((acc, telemetry) => {
        if (!acc[telemetry.deviceId]) {
          acc[telemetry.deviceId] = [];
        }
        acc[telemetry.deviceId].push(telemetry);
        return acc;
      }, {} as Record<string, TelemetryData[]>);

      // Process each device's telemetry
      for (const [deviceId, deviceTelemetry] of Object.entries(telemetryByDevice)) {
        const deviceResults = await this.evaluateDeviceTelemetry(deviceId, deviceTelemetry);
        results.push(...deviceResults);
      }

      const endTime = performance.now();
      const totalTime = endTime - startTime;
      
      this.emit('evaluationComplete', {
        totalTelemetryPoints: telemetryData.length,
        totalResults: results.length,
        evaluationTime: totalTime,
        triggeredAlerts: results.filter(r => r.triggered).length,
      });

      return results;
    } catch (error) {
      console.error('Error in telemetry evaluation:', error);
      this.emit('error', error);
      throw new AlertEngineError('Telemetry evaluation failed', 'EVALUATION_ERROR');
    }
  }

  private async evaluateDeviceTelemetry(deviceId: string, telemetryData: TelemetryData[]): Promise<EvaluationResult[]> {
    const results: EvaluationResult[] = [];
    const deviceRules = Array.from(this.ruleCache.values()).filter(rule => 
      !rule.deviceId || rule.deviceId === deviceId
    );

    for (const telemetry of telemetryData) {
      const deviceResults = await Promise.all(
        deviceRules.map(rule => this.evaluateRule(rule, telemetry, telemetryData))
      );
      
      results.push(...deviceResults);
    }

    return results;
  }

  private async evaluateRule(rule: AlertRule, telemetry: TelemetryData, allTelemetry: TelemetryData[]): Promise<EvaluationResult> {
    const startTime = performance.now();
    
    try {
      // Check cooldown
      const now = new Date();
      const cached = this.evaluationCache[rule.id];
      
      if (cached && cached.cooldownUntil > now) {
        return {
          ruleId: rule.id,
          triggered: false,
          value: 0,
          threshold: rule.threshold,
          message: 'Rule in cooldown period',
          evaluationTime: 0,
        };
      }

      // Check debounce
      const debounceState = this.debounceState[rule.id];
      if (debounceState) {
        const timeSinceLastTrigger = now.getTime() - debounceState.lastTrigger.getTime();
        
        if (timeSinceLastTrigger < rule.debounceSeconds * 1000) {
          debounceState.pendingCount++;
          return {
            ruleId: rule.id,
            triggered: false,
            value: 0,
            threshold: rule.threshold,
            message: 'Rule debounced',
            evaluationTime: 0,
          };
        }
      }

      // Create evaluation context
      const context: RuleEvaluationContext = {
        rule,
        telemetry,
        previousTelemetry: allTelemetry[allTelemetry.length - 2],
        timeWindow: allTelemetry.slice(-10), // Last 10 data points
        evaluationTime: new Date(),
      };

      // Evaluate rule in worker thread
      const result = await this.evaluateInWorker(rule, context);
      
      // Update cache
      this.evaluationCache[rule.id] = {
        rule,
        lastEvaluation: now,
        evaluationCount: (cached?.evaluationCount || 0) + 1,
        cooldownUntil: result.triggered 
          ? new Date(now.getTime() + rule.cooldownMinutes * 60 * 1000)
          : cached?.cooldownUntil || now,
      };

      // Update debounce state
      if (result.triggered) {
        this.debounceState[rule.id] = {
          lastTrigger: now,
          pendingCount: 0,
          windowStart: now,
        };
        delete this.debounceState[rule.id];
      }

      const endTime = performance.now();
      result.executionTime = endTime - startTime;

      return result;
    } catch (error) {
      console.error(`Error evaluating rule ${rule.id}:`, error);
      throw new AlertEngineError(`Rule evaluation failed: ${error.message}`, 'RULE_EVALUATION_ERROR');
    }
  }

  private async evaluateInWorker(rule: AlertRule, context: RuleEvaluationContext): Promise<EvaluationResult> {
    return new Promise((resolve, reject) => {
      const worker = this.getAvailableWorker();
      
      const timeout = setTimeout(() => {
        reject(new Error('Rule evaluation timeout'));
      }, 5000); // 5 second timeout

      const messageHandler = (message: WorkerResponse) => {
        clearTimeout(timeout);
        if (message.type === 'evaluation_result') {
          if (message.error) {
            reject(new Error(message.error));
          } else {
            resolve(message.data);
          }
        }
      };

      worker.on('message', messageHandler);
      worker.postMessage({
        type: 'evaluate_rule',
        data: { rule, context }
      });
    });
  }

  private getAvailableWorker(): Worker {
    // Find an available worker
    for (const worker of this.workerPool) {
      if (!worker.busy) {
        worker.busy = true;
        return worker;
      }
    }
    
    throw new Error('No available workers');
  }

  private releaseWorker(worker: Worker): void {
    worker.busy = false;
  }

  async evaluateCondition(
    condition: AlertCondition,
    value: number,
    threshold: number,
    context: RuleEvaluationContext
  ): Promise<boolean> {
    const metricValue = context.telemetry.metrics[context.rule.metric];
    
    switch (condition) {
      case AlertCondition.GREATER_THAN:
        return metricValue > threshold;
      
      case AlertCondition.GREATER_THAN_OR_EQUAL:
        return metricValue >= threshold;
      
      case AlertCondition.LESS_THAN:
        return metricValue < threshold;
      
      case AlertCondition.LESS_THAN_OR_EQUAL:
        return metricValue <= threshold;
      
      case AlertCondition.EQUAL:
        return metricValue === threshold;
      
      case AlertCondition.NOT_EQUAL:
        return metricValue !== threshold;
      
      case AlertCondition.IN_RANGE:
        return metricValue >= threshold && metricValue <= (threshold as number) + 10; // Assume range width of 10
      
      case AlertCondition.OUT_OF_RANGE:
        return metricValue < threshold || metricValue > (threshold as number) + 10;
      
      case AlertCondition.RATE_OF_CHANGE:
        if (!context.previousTelemetry) return false;
        const prevValue = context.previousTelemetry.metrics[context.rule.metric];
        const rateOfChange = Math.abs((metricValue - prevValue) / prevValue) * 100;
        return rateOfChange > 50; // 50% change threshold
      
      case AlertCondition.ANOMALY_DETECTION:
        return this.detectAnomaly(context.timeWindow, metricValue);
      
      case AlertCondition.MISSING_DATA:
        const lastDataTime = Math.max(...context.timeWindow.map(t => t.timestamp.getTime()));
        const now = context.evaluationTime.getTime();
        return (now - lastDataTime) > (rule.debounceSeconds * 1000);
      
      default:
        return false;
    }
  }

  private detectAnomaly(timeWindow: TelemetryData[], currentValue: number): boolean {
    if (timeWindow.length < 5) return false;
    
    const values = timeWindow.map(t => t.metrics[Object.keys(timeWindow[0].metrics)[0]]).filter(v => v !== null);
    const mean = values.reduce((sum, val) => sum + val, 0) / values.length;
    const stdDev = Math.sqrt(values.reduce((sum, val) => sum + Math.pow(val - mean, 2), 0) / values.length);
    
    // Simple anomaly detection: 3 standard deviations from mean
    const threshold = mean + (3 * stdDev);
    return currentValue > threshold;
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;
    
    // Terminate all workers
    await Promise.all(
      this.workerPool.map(worker => {
        worker.terminate();
      })
    );
    
    this.ruleCache.clear();
    this.evaluationCache = {};
    this.debounceState = {};
    this.evaluationQueue = [];
    
    this.emit('shutdown');
  }

  getStatistics(): {
    return {
      loadedRules: this.ruleCache.size,
      cacheSize: Object.keys(this.evaluationCache).length,
      debounceStateSize: Object.keys(this.debounceState).length,
      queueSize: this.evaluationQueue.length,
      activeWorkers: this.workerPool.filter(w => w.busy).length,
      maxWorkers: this.maxWorkers,
    };
  }

  // Health check method
  async healthCheck(): Promise<{ status: string; details: any }> {
    try {
      const dbHealth = await checkDbHealth();
      const redisHealth = await redisClient.ping();
      
      const stats = this.getStatistics();
      
      const status = (dbHealth && redisHealth) ? 'healthy' : 'unhealthy';
      
      return {
        status,
        details: {
          database: dbHealth ? 'connected' : 'disconnected',
          redis: redisHealth ? 'connected' : 'disconnected',
          ...stats,
        },
      };
    } catch (error) {
      return {
        status: 'error',
        details: { error: error.message },
      };
    }
  }
}
