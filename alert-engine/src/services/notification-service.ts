import axios, { AxiosError } from 'axios';
import { EventEmitter } from 'events';
import { 
  AlertEvent, 
  NotificationChannel, 
  WebhookConfig, 
  EmailConfig,
  NotificationError,
  AlertSeverity
} from '../models/types';

interface NotificationAttempt {
  id: string;
  alertEventId: string;
  channelId: string;
  attempt: number;
  status: 'pending' | 'sent' | 'failed' | 'retry';
  timestamp: Date;
  error?: string;
}

export class NotificationService extends EventEmitter {
  private channels: Map<string, NotificationChannel> = new Map();
  private retryQueue: NotificationAttempt[] = [];
  private isProcessing = false;
  private maxRetries = 3;
  private retryDelay = 5000; // 5 seconds
  private timeout = 10000; // 10 seconds

  constructor() {
    super();
    this.loadNotificationChannels();
    this.startRetryProcessor();
  }

  private async loadNotificationChannels(): Promise<void> {
    try {
      const response = await fetch('/api/notification-channels');
      const channels: NotificationChannel[] = await response.json();
      
      this.channels.clear();
      channels.forEach(channel => {
        this.channels.set(channel.id, channel);
      });
      
      console.log(`Loaded ${channels.length} notification channels`);
    } catch (error) {
      console.error('Failed to load notification channels:', error);
    }
  }

  async sendNotification(alertEvent: AlertEvent): Promise<void> {
    const channels = Array.from(this.channels.values()).filter(ch => ch.isActive);
    
    if (channels.length === 0) {
      console.warn('No active notification channels found');
      return;
    }

    const attempts: NotificationAttempt[] = channels.map(channel => ({
      id: `${alertEvent.id}-${channel.id}`,
      alertEventId: alertEvent.id,
      channelId: channel.id,
      attempt: 1,
      status: 'pending' as const,
      timestamp: new Date(),
    }));

    this.retryQueue.push(...attempts);
    
    if (!this.isProcessing) {
      this.processQueue();
    }
  }

  private async processQueue(): Promise<void> {
    if (this.isProcessing || this.retryQueue.length === 0) {
      return;
    }

    this.isProcessing = true;

    while (this.retryQueue.length > 0) {
      const attempt = this.retryQueue.shift();
      if (!attempt) break;

      try {
        const channel = this.channels.get(attempt.channelId);
        if (!channel) {
          console.error(`Channel ${attempt.channelId} not found`);
          continue;
        }

        await this.sendToChannel(channel, attempt);
        
        // Log successful notification
        await this.logNotificationAttempt(attempt, 'sent');
        
        this.emit('notificationSent', {
          alertEventId: attempt.alertEventId,
          channelId: attempt.channelId,
          attempt: attempt.attempt,
        });
        
      } catch (error) {
        attempt.status = 'failed';
        attempt.error = error instanceof Error ? error.message : String(error);
        
        await this.logNotificationAttempt(attempt, 'failed');
        
        // Retry logic
        if (attempt.attempt < this.maxRetries) {
          attempt.status = 'retry';
          attempt.attempt += 1;
          attempt.timestamp = new Date(Date.now() + this.retryDelay * attempt.attempt);
          this.retryQueue.push(attempt);
          
          this.emit('notificationRetry', {
            alertEventId: attempt.alertEventId,
            channelId: attempt.channelId,
            attempt: attempt.attempt,
            error: attempt.error,
          });
        } else {
          this.emit('notificationFailed', {
            alertEventId: attempt.alertEventId,
            channelId: attempt.channelId,
            attempts: attempt.attempt,
            error: attempt.error,
          });
        }
      }
    }

    this.isProcessing = false;
  }

  private async sendToChannel(channel: NotificationChannel, attempt: NotificationAttempt): Promise<void> {
    switch (channel.type) {
      case 'webhook':
        await this.sendWebhook(channel.config as WebhookConfig, attempt);
        break;
      case 'email':
        await this.sendEmail(channel.config as EmailConfig, attempt);
        break;
      case 'sms':
        await this.sendSMS(channel.config, attempt);
        break;
      case 'push':
        await this.sendPushNotification(channel.config, attempt);
        break;
      default:
        throw new NotificationError(`Unknown channel type: ${channel.type}`, channel.type);
    }
  }

  private async sendWebhook(config: WebhookConfig, attempt: NotificationAttempt): Promise<void> {
    const payload = {
      id: attempt.alertEventId,
      severity: 'high', // This should come from the alert event
      message: 'Alert triggered', // This should come from the alert event
      timestamp: new Date().toISOString(),
      attempt: attempt.attempt,
    };

    const headers = {
      'Content-Type': 'application/json',
      'User-Agent': 'AlertEngine/1.0',
      ...config.headers,
    };

    // Add signature if secret is provided
    if (config.secret) {
      const signature = this.generateSignature(payload, config.secret);
      headers['X-Signature'] = signature;
    }

    const response = await axios({
      method: config.method || 'POST',
      url: config.url,
      data: payload,
      headers,
      timeout: config.timeout || this.timeout,
      validateStatus: (status) => status >= 200 && status < 300,
    });

    if (response.status < 200 || response.status >= 300) {
      throw new NotificationError(
        `Webhook failed with status ${response.status}`,
        'webhook'
      );
    }
  }

  private async sendEmail(config: EmailConfig, attempt: NotificationAttempt): Promise<void> {
    const emailContent = this.generateEmailContent(attempt);
    
    const payload = {
      host: config.smtpHost,
      port: config.smtpPort,
      secure: config.smtpPort === 465,
      auth: {
        user: config.username,
        pass: config.password,
      },
      from: config.from,
      to: config.to.join(','),
      subject: config.subject,
      text: emailContent.text,
      html: emailContent.html,
    };

    // This would typically use a library like nodemailer
    const response = await fetch('/api/send-email', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      throw new NotificationError(
        `Email sending failed: ${response.statusText}`,
        'email'
      );
    }
  }

  private async sendSMS(config: any, attempt: NotificationAttempt): Promise<void> {
    const smsContent = this.generateSMSContent(attempt);
    
    const payload = {
      to: config.phoneNumber,
      message: smsContent,
      from: config.fromNumber,
    };

    const response = await fetch('/api/send-sms', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      throw new NotificationError(
        `SMS sending failed: ${response.statusText}`,
        'sms'
      );
    }
  }

  private async sendPushNotification(config: any, attempt: NotificationAttempt): Promise<void> {
    const pushContent = this.generatePushContent(attempt);
    
    const payload = {
      tokens: config.tokens,
      notification: {
        title: pushContent.title,
        body: pushContent.body,
        icon: pushContent.icon,
        badge: pushContent.badge,
        sound: 'default',
      },
      data: {
        alertId: attempt.alertEventId,
        type: 'alert',
      },
    };

    const response = await fetch('/api/send-push', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      throw new NotificationError(
        `Push notification failed: ${response.statusText}`,
        'push'
      );
    }
  }

  private generateSignature(payload: any, secret: string): string {
    // HMAC-SHA256 signature
    const crypto = require('crypto');
    const hmac = crypto.createHmac('sha256', secret);
    hmac.update(JSON.stringify(payload));
    return hmac.digest('hex');
  }

  private generateEmailContent(attempt: NotificationAttempt): { text: string; html: string } {
    const text = `
Alert Notification

Alert ID: ${attempt.alertEventId}
Attempt: ${attempt.attempt}
Timestamp: ${attempt.timestamp.toISOString()}

This is an automated alert notification from the IoT Alert Engine.
    `.trim();

    const html = `
<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>IoT Alert Notification</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 0; padding: 20px; background-color: #f5f5f5; }
        .container { max-width: 600px; margin: 0 auto; background-color: white; padding: 30px; border-radius: 8px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
        .header { border-bottom: 2px solid #e74c3c; padding-bottom: 20px; margin-bottom: 20px; }
        .alert-id { font-size: 18px; font-weight: bold; color: #e74c3c; }
        .details { margin: 20px 0; }
        .detail-row { margin: 10px 0; }
        .label { font-weight: bold; color: #333; }
        .footer { margin-top: 30px; padding-top: 20px; border-top: 1px solid #eee; font-size: 12px; color: #666; }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🚨 IoT Alert Notification</h1>
            <div class="alert-id">Alert ID: ${attempt.alertEventId}</div>
        </div>
        <div class="details">
            <div class="detail-row">
                <span class="label">Attempt:</span> ${attempt.attempt}
            </div>
            <div class="detail-row">
                <span class="label">Timestamp:</span> ${attempt.timestamp.toISOString()}
            </div>
            <div class="detail-row">
                <span class="label">Status:</span> ${attempt.status}
            </div>
        </div>
        <div class="footer">
            This is an automated alert notification from the IoT Alert Engine.
            Please do not reply to this email.
        </div>
    </div>
</body>
</html>
    `.trim();

    return { text, html };
  }

  private generateSMSContent(attempt: NotificationAttempt): string {
    return `🚨 IoT Alert: ${attempt.alertEventId}. Attempt ${attempt.attempt}. ${attempt.timestamp.toISOString()}`;
  }

  private generatePushContent(attempt: NotificationAttempt): { title: string; body: string; icon?: string; badge?: string } {
    return {
      title: 'IoT Alert',
      body: `Alert ${attempt.alertEventId} triggered`,
      icon: '/icons/alert-icon.png',
      badge: '/icons/badge.png',
    };
  }

  private async logNotificationAttempt(attempt: NotificationAttempt, status: 'sent' | 'failed'): Promise<void> {
    try {
      await fetch('/api/notification-log', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          alertEventId: attempt.alertEventId,
          channelId: attempt.channelId,
          status,
          responseCode: status === 'sent' ? 200 : 500,
          responseMessage: attempt.error || 'Notification sent successfully',
          attemptCount: attempt.attempt,
          timestamp: attempt.timestamp,
        }),
      });
    } catch (error) {
      console.error('Failed to log notification attempt:', error);
    }
  }

  private startRetryProcessor(): void {
    setInterval(() => {
      if (this.retryQueue.length > 0 && !this.isProcessing) {
        this.processQueue();
      }
    }, 5000); // Check every 5 seconds
  }

  async addNotificationChannel(channel: NotificationChannel): Promise<void> {
    try {
      const response = await fetch('/api/notification-channels', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(channel),
      });

      if (!response.ok) {
        throw new NotificationError('Failed to add notification channel', channel.type);
      }

      const newChannel = await response.json();
      this.channels.set(newChannel.id, newChannel);
      
      this.emit('channelAdded', newChannel);
    } catch (error) {
      console.error('Failed to add notification channel:', error);
      throw error;
    }
  }

  async removeNotificationChannel(channelId: string): Promise<void> {
    try {
      const response = await fetch(`/api/notification-channels/${channelId}`, {
        method: 'DELETE',
      });

      if (!response.ok) {
        throw new NotificationError('Failed to remove notification channel', 'unknown');
      }

      this.channels.delete(channelId);
      
      this.emit('channelRemoved', channelId);
    } catch (error) {
      console.error('Failed to remove notification channel:', error);
      throw error;
    }
  }

  async updateNotificationChannel(channelId: string, updates: Partial<NotificationChannel>): Promise<void> {
    try {
      const response = await fetch(`/api/notification-channels/${channelId}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(updates),
      });

      if (!response.ok) {
        throw new NotificationError('Failed to update notification channel', 'unknown');
      }

      const updatedChannel = await response.json();
      this.channels.set(channelId, updatedChannel);
      
      this.emit('channelUpdated', updatedChannel);
    } catch (error) {
      console.error('Failed to update notification channel:', error);
      throw error;
    }
  }

  getNotificationChannels(): NotificationChannel[] {
    return Array.from(this.channels.values());
  }

  getChannelStatus(channelId: string): { active: boolean; lastAttempt?: Date; errorRate?: number } {
    const channel = this.channels.get(channelId);
    if (!channel) {
      throw new NotificationError('Channel not found', 'unknown');
    }

    return {
      active: channel.isActive,
      lastAttempt: channel.lastAttempt,
      errorRate: channel.retryCount > 0 ? (channel.retryCount / (channel.retryCount + 1)) * 100 : 0,
    };
  }

  async testNotificationChannel(channelId: string): Promise<{ success: boolean; message: string }> {
    try {
      const channel = this.channels.get(channelId);
      if (!channel) {
        return { success: false, message: 'Channel not found' };
      }

      const testAlert: AlertEvent = {
        id: 'test-' + Date.now(),
        ruleId: 'test-rule',
        deviceId: 'test-device',
        metric: 'test-metric',
        value: 0,
        threshold: 0,
        severity: AlertSeverity.LOW,
        message: 'This is a test notification',
        triggeredAt: new Date(),
      };

      const testAttempt: NotificationAttempt = {
        id: `test-${channelId}-${Date.now()}`,
        alertEventId: testAlert.id,
        channelId: channelId,
        attempt: 1,
        status: 'pending',
        timestamp: new Date(),
      };

      await this.sendToChannel(channel, testAttempt);
      
      return { success: true, message: 'Test notification sent successfully' };
    } catch (error) {
      return { 
        success: false, 
        message: error instanceof Error ? error.message : 'Test failed' 
      };
    }
  }

  getQueueStatus(): {
    pending: number;
    processing: boolean;
    retrying: number;
    failed: number;
  } {
    const pending = this.retryQueue.filter(a => a.status === 'pending').length;
    const retrying = this.retryQueue.filter(a => a.status === 'retry').length;
    const failed = this.retryQueue.filter(a => a.status === 'failed').length;

    return {
      pending,
      processing: this.isProcessing,
      retrying,
      failed,
    };
  }

  async shutdown(): Promise<void> {
    // Wait for current processing to complete
    while (this.isProcessing) {
      await new Promise(resolve => setTimeout(resolve, 1000));
    }

    this.removeAllListeners();
    this.channels.clear();
    this.retryQueue = [];
    
    console.log('Notification service shutdown complete');
  }
}
