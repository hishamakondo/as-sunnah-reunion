const https = require('https');
const http = require('http');
const { URL } = require('url');

/**
 * Dispatches an outgoing webhook event to Zapier, SMS Gateway, or external webhooks
 */
function dispatchWebhook(webhookUrl, eventName, payload) {
  if (!webhookUrl) return Promise.resolve({ skipped: true });

  return new Promise((resolve) => {
    try {
      const parsedUrl = new URL(webhookUrl);
      const isHttps = parsedUrl.protocol === 'https:';
      const client = isHttps ? https : http;

      const bodyData = JSON.stringify({
        event: eventName,
        timestamp: new Date().toISOString(),
        data: payload
      });

      const options = {
        hostname: parsedUrl.hostname,
        port: parsedUrl.port || (isHttps ? 443 : 80),
        path: parsedUrl.pathname + parsedUrl.search,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(bodyData),
          'User-Agent': 'SunnahPay-Webhook-Dispatcher/1.0'
        },
        timeout: 5000
      };

      const req = client.request(options, (res) => {
        let respData = '';
        res.on('data', chunk => { respData += chunk; });
        res.on('end', () => {
          console.log(`[Webhook Connector] Dispatched ${eventName} - Status ${res.statusCode}`);
          resolve({ success: res.statusCode >= 200 && res.statusCode < 300, statusCode: res.statusCode });
        });
      });

      req.on('error', (err) => {
        console.error('[Webhook Connector] Dispatch error:', err.message);
        resolve({ success: false, error: err.message });
      });

      req.write(bodyData);
      req.end();
    } catch (e) {
      console.error('[Webhook Connector] Invalid URL:', e.message);
      resolve({ success: false, error: e.message });
    }
  });
}

module.exports = { dispatchWebhook };
