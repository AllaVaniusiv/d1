import express from 'express';
import cors from 'cors';
import helmet from 'helmet';
import compression from 'compression';
import morgan from 'morgan';
import { createServer } from 'http';
import { WebSocketServer } from 'ws';
import { config } from 'dotenv';
import { EvaluationEngine } from './core/evaluation-engine';
import { IngestionService } from './services/ingestion-service';
import { NotificationService } from './services/notification-service';
import { redisClient, dbPool } from './config/database';
import { TelemetryData, AlertEvent } from './models/types';

// Load environment variables
config();

class AlertEngineServer {
  private app: express.Application;
  private server: any;
  private wss: WebSocketServer;
  private evaluationEngine: EvaluationEngine;
  private ingestionService: IngestionService;
  private notificationService: NotificationService;
  private port: number;

  constructor() {
    this.port = parseInt(process.env.PORT || '3000');
    this.app = express();
    this.setupMiddleware();
    this.setupRoutes();
    this.setupServices();
    this.setupWebSocket();
  }

  private setupMiddleware(): void {
    // Security middleware
    this.app.use(helmet({
      contentSecurityPolicy: {
        directives: {
          defaultSrc: ["'self'"],
          styleSrc: ["'self'", "'unsafe-inline'"],
          scriptSrc: ["'self'"],
          imgSrc: ["'self'", "data:", "https:"],
        },
      },
    }));

    // CORS middleware
    this.app.use(cors({
      origin: process.env.CORS_ORIGIN || '*',
      methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
      allowedHeaders: ['Content-Type', 'Authorization'],
    }));

    // Compression middleware
    this.app.use(compression());

    // Request logging
    this.app.use(morgan('combined'));

    // Body parsing
    this.app.use(express.json({ limit: '10mb' }));
    this.app.use(express.urlencoded({ extended: true, limit: '10mb' }));
  }

  private setupRoutes(): void {
    // Health check endpoint
    this.app.get('/health', async (req, res) => {
      try {
        const engineHealth = await this.evaluationEngine.healthCheck();
        const ingestionHealth = await this.ingestionService.healthCheck();
        
        const overallHealth = engineHealth.status === 'healthy' && ingestionHealth.status === 'healthy' 
          ? 'healthy' 
          : 'unhealthy';

        res.json({
          status: overallHealth,
          timestamp: new Date().toISOString(),
          services: {
            evaluation: engineHealth,
            ingestion: ingestionHealth,
            database: await this.checkDatabaseHealth(),
            redis: await this.checkRedisHealth(),
          },
        });
      } catch (error) {
        res.status(500).json({
          status: 'error',
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Metrics endpoint
    this.app.get('/metrics', async (req, res) => {
      try {
        const engineStats = this.evaluationEngine.getStatistics();
        const ingestionMetrics = await this.ingestionService.getMetrics();
        const queueInfo = await this.ingestionService.getQueueInfo();
        const notificationQueue = this.notificationService.getQueueStatus();

        res.json({
          timestamp: new Date().toISOString(),
          evaluation: engineStats,
          ingestion: ingestionMetrics,
          queue: queueInfo,
          notifications: notificationQueue,
        });
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Telemetry ingestion endpoint
    this.app.post('/api/telemetry', async (req, res) => {
      try {
        const telemetryData: TelemetryData[] = Array.isArray(req.body) ? req.body : [req.body];
        
        // Validate telemetry data
        for (const telemetry of telemetryData) {
          if (!telemetry.deviceId || !telemetry.timestamp || !telemetry.metrics) {
            return res.status(400).json({
              error: 'Invalid telemetry data: missing required fields',
            });
          }
        }

        await this.ingestionService.ingestTelemetry(telemetryData);
        
        res.json({
          success: true,
          processed: telemetryData.length,
          timestamp: new Date().toISOString(),
        });
      } catch (error) {
        console.error('Error ingesting telemetry:', error);
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Alert rules endpoints
    this.app.get('/api/rules', async (req, res) => {
      try {
        // This would typically query the database
        const rules = await this.evaluationEngine.loadRules();
        res.json(rules);
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    this.app.post('/api/rules', async (req, res) => {
      try {
        // Create new alert rule
        const rule = req.body;
        // Implementation would save to database
        res.json({ success: true, rule });
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Alert events endpoints
    this.app.get('/api/alerts', async (req, res) => {
      try {
        // Query parameters
        const { limit = 100, offset = 0, severity, acknowledged } = req.query;
        
        // This would typically query the database
        const alerts = []; // Implementation would fetch from database
        
        res.json({
          alerts,
          total: alerts.length,
          limit: parseInt(limit as string),
          offset: parseInt(offset as string),
        });
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    this.app.post('/api/alerts/:id/acknowledge', async (req, res) => {
      try {
        const { id } = req.params;
        const { acknowledgedBy } = req.body;
        
        // Implementation would update alert in database
        res.json({ success: true });
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Notification channels endpoints
    this.app.get('/api/notification-channels', async (req, res) => {
      try {
        const channels = this.notificationService.getNotificationChannels();
        res.json(channels);
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    this.app.post('/api/notification-channels', async (req, res) => {
      try {
        const channel = req.body;
        await this.notificationService.addNotificationChannel(channel);
        res.json({ success: true, channel });
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Test notification endpoint
    this.app.post('/api/notification-channels/:id/test', async (req, res) => {
      try {
        const { id } = req.params;
        const result = await this.notificationService.testNotificationChannel(id);
        res.json(result);
      } catch (error) {
        res.status(500).json({
          error: error instanceof Error ? error.message : 'Unknown error',
        });
      }
    });

    // Error handling middleware
    this.app.use((err: any, req: express.Request, res: express.Response, next: express.NextFunction) => {
      console.error('Unhandled error:', err);
      res.status(500).json({
        error: err.message || 'Internal server error',
        timestamp: new Date().toISOString(),
      });
    });

    // 404 handler
    this.app.use((req, res) => {
      res.status(404).json({
        error: 'Endpoint not found',
        path: req.path,
        timestamp: new Date().toISOString(),
      });
    });
  }

  private setupServices(): void {
    // Initialize services
    this.evaluationEngine = new EvaluationEngine(parseInt(process.env.WORKER_COUNT || '4'));
    this.ingestionService = new IngestionService(redisClient);
    this.notificationService = new NotificationService();

    // Set up event listeners
    this.setupEventListeners();
  }

  private setupEventListeners(): void {
    // Telemetry events
    this.ingestionService.on('telemetryReceived', async (telemetryData: TelemetryData[]) => {
      try {
        const results = await this.evaluationEngine.evaluateTelemetry(telemetryData);
        
        // Process triggered alerts
        const triggeredAlerts = results.filter(r => r.triggered);
        for (const result of triggeredAlerts) {
          const alertEvent: AlertEvent = {
            id: `alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
            ruleId: result.ruleId,
            deviceId: telemetryData[0]?.deviceId || 'unknown',
            metric: 'temperature', // This would come from the rule
            value: result.value,
            threshold: result.threshold,
            severity: 'medium', // This would come from the rule
            message: result.message,
            triggeredAt: new Date(),
          };
          
          // Send notification
          await this.notificationService.sendNotification(alertEvent);
          
          // Broadcast to WebSocket clients
          this.broadcastAlert(alertEvent);
        }
      } catch (error) {
        console.error('Error processing telemetry:', error);
      }
    });

    // Evaluation events
    this.evaluationEngine.on('evaluationComplete', (data) => {
      console.log('Evaluation completed:', data);
      this.broadcastMetrics(data);
    });

    // Notification events
    this.notificationService.on('notificationSent', (data) => {
      console.log('Notification sent:', data);
    });

    this.notificationService.on('notificationFailed', (data) => {
      console.error('Notification failed:', data);
    });

    // Error events
    this.evaluationEngine.on('error', (error) => {
      console.error('Evaluation engine error:', error);
    });

    this.ingestionService.on('error', (error) => {
      console.error('Ingestion service error:', error);
    });

    this.notificationService.on('error', (error) => {
      console.error('Notification service error:', error);
    });
  }

  private setupWebSocket(): void {
    this.server = createServer(this.app);
    this.wss = new WebSocketServer({ 
      server: this.server,
      path: '/ws',
    });

    this.wss.on('connection', (ws, req) => {
      console.log('WebSocket client connected');
      
      // Send initial status
      ws.send(JSON.stringify({
        type: 'connection',
        data: { status: 'connected', timestamp: new Date().toISOString() },
      }));

      // Handle client messages
      ws.on('message', (message) => {
        try {
          const data = JSON.parse(message.toString());
          this.handleWebSocketMessage(ws, data);
        } catch (error) {
          console.error('Invalid WebSocket message:', error);
        }
      });

      // Handle client disconnect
      ws.on('close', () => {
        console.log('WebSocket client disconnected');
      });

      // Handle errors
      ws.on('error', (error) => {
        console.error('WebSocket error:', error);
      });
    });
  }

  private handleWebSocketMessage(ws: any, data: any): void {
    switch (data.type) {
      case 'subscribe':
        // Handle subscription to specific data streams
        if (data.channel === 'alerts') {
          ws.alertSubscription = true;
        } else if (data.channel === 'metrics') {
          ws.metricsSubscription = true;
        }
        break;
      
      case 'unsubscribe':
        // Handle unsubscription
        ws.alertSubscription = false;
        ws.metricsSubscription = false;
        break;
      
      default:
        console.log('Unknown WebSocket message type:', data.type);
    }
  }

  private broadcastAlert(alert: AlertEvent): void {
    const message = JSON.stringify({
      type: 'alert',
      data: alert,
      timestamp: new Date().toISOString(),
    });

    this.wss.clients.forEach((client: any) => {
      if (client.readyState === 1 && client.alertSubscription) { // WebSocket.OPEN
        client.send(message);
      }
    });
  }

  private broadcastMetrics(data: any): void {
    const message = JSON.stringify({
      type: 'metrics',
      data,
      timestamp: new Date().toISOString(),
    });

    this.wss.clients.forEach((client: any) => {
      if (client.readyState === 1 && client.metricsSubscription) { // WebSocket.OPEN
        client.send(message);
      }
    });
  }

  private async checkDatabaseHealth(): Promise<{ status: string; details: any }> {
    try {
      const client = await dbPool.connect();
      await client.query('SELECT 1');
      client.release();
      return { status: 'connected', details: {} };
    } catch (error) {
      return { 
        status: 'disconnected', 
        details: { error: error instanceof Error ? error.message : 'Unknown error' } 
      };
    }
  }

  private async checkRedisHealth(): Promise<{ status: string; details: any }> {
    try {
      await redisClient.ping();
      return { status: 'connected', details: {} };
    } catch (error) {
      return { 
        status: 'disconnected', 
        details: { error: error instanceof Error ? error.message : 'Unknown error' } 
      };
    }
  }

  async start(): Promise<void> {
    try {
      console.log('Starting IoT Alert Engine...');
      
      // Start services
      await this.ingestionService.start();
      await this.evaluationEngine.loadRules();
      
      // Start HTTP server
      this.server.listen(this.port, () => {
        console.log(`IoT Alert Engine server running on port ${this.port}`);
        console.log(`WebSocket server available at ws://localhost:${this.port}/ws`);
        console.log('Health check available at http://localhost:${this.port}/health');
        console.log('Metrics available at http://localhost:${this.port}/metrics');
      });
      
      // Graceful shutdown handling
      this.setupGracefulShutdown();
      
    } catch (error) {
      console.error('Failed to start server:', error);
      process.exit(1);
    }
  }

  private setupGracefulShutdown(): void {
    const shutdown = async (signal: string) => {
      console.log(`\nReceived ${signal}. Starting graceful shutdown...`);
      
      try {
        // Stop accepting new connections
        this.server.close();
        
        // Shutdown services
        await this.ingestionService.shutdown();
        await this.evaluationEngine.shutdown();
        await this.notificationService.shutdown();
        
        // Close database connections
        await dbPool.end();
        await redisClient.quit();
        
        console.log('Graceful shutdown completed');
        process.exit(0);
      } catch (error) {
        console.error('Error during shutdown:', error);
        process.exit(1);
      }
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));
  }
}

// Start the server
const server = new AlertEngineServer();
server.start().catch((error) => {
  console.error('Failed to start IoT Alert Engine:', error);
  process.exit(1);
});
