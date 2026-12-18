const { app } = require('@azure/functions');
const crypto = require('crypto');

app.http('ok', {
  methods: ['GET'],
  authLevel: 'anonymous',
  route: 'ok',
  handler: async () => ({
    status: 200,
    jsonBody: { status: 'ok', service: 'azure-functions-sut' },
  }),
});

app.http('orders', {
  methods: ['POST'],
  authLevel: 'anonymous',
  route: 'orders',
  handler: async (request) => {
    const auth = request.headers.get('authorization') || '';
    if (!auth.startsWith('Bearer ')) {
      return { status: 401, jsonBody: { error: 'missing_bearer_token' } };
    }
    let body = {};
    try {
      body = await request.json();
    } catch (_) {
      body = {};
    }
    return {
      status: 201,
      jsonBody: {
        order_id: crypto.randomUUID(),
        received: body,
        authenticated: true,
      },
    };
  },
});

app.http('slow', {
  methods: ['GET'],
  authLevel: 'anonymous',
  route: 'slow',
  handler: async (request) => {
    const rawMs = Number(request.query.get('ms') || '100');
    const ms = Math.min(Math.max(Number.isFinite(rawMs) ? rawMs : 100, 0), 10000);
    await new Promise((resolve) => setTimeout(resolve, ms));
    return { status: 200, jsonBody: { delayed_ms: ms } };
  },
});

app.http('fail', {
  methods: ['GET'],
  authLevel: 'anonymous',
  route: 'fail',
  handler: async (request) => {
    const rawRate = Number(request.query.get('rate') || '1.0');
    const rate = Math.min(Math.max(Number.isFinite(rawRate) ? rawRate : 1.0, 0), 1);
    if (Math.random() < rate) {
      return { status: 500, jsonBody: { status: 'error', injected: true } };
    }
    return { status: 200, jsonBody: { status: 'ok', injected: false } };
  },
});

app.http('xml', {
  methods: ['GET'],
  authLevel: 'anonymous',
  route: 'xml',
  handler: async () => ({
    status: 200,
    headers: { 'Content-Type': 'application/xml' },
    body: '<ok><service>azure-functions-sut</service></ok>',
  }),
});

app.http('oauth_token', {
  methods: ['POST'],
  authLevel: 'anonymous',
  route: 'oauth/token',
  handler: async () => ({
    status: 200,
    jsonBody: {
      access_token: 'azperf-mock-token-' + crypto.randomBytes(8).toString('hex'),
      token_type: 'Bearer',
      expires_in: 300,
    },
  }),
});
