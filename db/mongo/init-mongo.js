const dbName = 'frauddb';
const fdb = db.getSiblingDB(dbName);

fdb.createUser({
  user: process.env.MONGO_APP_USER,
  pwd: process.env.MONGO_APP_PASSWORD,
  roles: [{ role: 'readWrite', db: dbName }, { role: 'dbAdmin', db: dbName }]
});

fdb.createUser({
  user: process.env.MONGO_API_USER,
  pwd: process.env.MONGO_API_PASSWORD,
  roles: [{ role: 'read', db: dbName }]
});

fdb.createCollection('fraud_alerts', {
  validator: {
    $jsonSchema: {
      bsonType: 'object',
      required: ['_id', 'transaction_id', 'risk_score', 'reasons', 'amount', 'type'],
      properties: {
        transaction_id: { bsonType: 'string' },
        risk_score: { bsonType: 'number', minimum: 0, maximum: 1 },
        reasons: { bsonType: 'array', items: { bsonType: 'string' } },
        amount: { bsonType: 'number', minimum: 0 },
        type: { enum: ['PAYMENT', 'TRANSFER', 'CASH_OUT', 'CASH_IN', 'DEBIT'] }
      }
    }
  },
  validationLevel: 'moderate'
});

fdb.createCollection('graph_edges', {
  validator: {
    $jsonSchema: {
      bsonType: 'object',
      required: ['_id', 'source', 'target', 'tx_count', 'total_amount'],
      properties: {
        source: { bsonType: 'string' },
        target: { bsonType: 'string' },
        tx_count: { bsonType: ['int', 'long'], minimum: 1 },
        total_amount: { bsonType: 'number', minimum: 0 }
      }
    }
  },
  validationLevel: 'moderate'
});

['stream_metrics_minute', 'stream_metrics_by_type', 'pipeline_metrics', 'pipeline_runs',
 'data_quality', 'graph_nodes', 'graph_hubs', 'graph_communities', 'ml_metrics',
 'fraud_explanations'].forEach(function (name) { fdb.createCollection(name); });

fdb.stream_metrics_minute.createIndex({ window_start: 1 });
fdb.pipeline_metrics.createIndex({ query: 1, batch_id: 1 });
fdb.graph_nodes.createIndex({ in_degree: -1 });
fdb.graph_nodes.createIndex({ suspect_subgraph: 1 });
fdb.graph_edges.createIndex({ source: 1 });
fdb.graph_edges.createIndex({ target: 1 });
fdb.graph_edges.createIndex({ suspect_subgraph: 1 });
fdb.fraud_alerts.createIndex({ risk_score: -1 });
fdb.fraud_alerts.createIndex({ orig_account: 1 });
fdb.fraud_explanations.createIndex({ transaction_id: 1 }, { unique: true });

print('Data Lab frauddb initialisé.');
