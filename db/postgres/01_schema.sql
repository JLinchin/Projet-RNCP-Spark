SET client_min_messages = WARNING;

CREATE TABLE IF NOT EXISTS account_types (
    code        VARCHAR(10) PRIMARY KEY,
    label       TEXT        NOT NULL
);

INSERT INTO account_types (code, label) VALUES
    ('CUSTOMER', 'Compte client (préfixe C)'),
    ('MERCHANT', 'Compte commerçant (préfixe M)')
ON CONFLICT (code) DO NOTHING;

CREATE TABLE IF NOT EXISTS transaction_types (
    code            VARCHAR(10) PRIMARY KEY,
    label           TEXT        NOT NULL,
    debits_origin   BOOLEAN     NOT NULL
);

INSERT INTO transaction_types (code, label, debits_origin) VALUES
    ('PAYMENT',  'Paiement chez un commerçant',          TRUE),
    ('TRANSFER', 'Virement vers un autre client',        TRUE),
    ('CASH_OUT', 'Retrait d''espèces auprès d''un agent', TRUE),
    ('CASH_IN',  'Dépôt d''espèces auprès d''un agent',   FALSE),
    ('DEBIT',    'Prélèvement / débit bancaire',          TRUE)
ON CONFLICT (code) DO NOTHING;

CREATE TABLE IF NOT EXISTS accounts (
    account_id      VARCHAR(20) PRIMARY KEY,
    account_type    VARCHAR(10) NOT NULL REFERENCES account_types (code),
    first_seen      TIMESTAMPTZ,
    last_seen       TIMESTAMPTZ,
    CONSTRAINT chk_account_id_format CHECK (account_id ~ '^[CM][0-9]+$'),
    CONSTRAINT chk_account_dates CHECK (first_seen IS NULL OR last_seen IS NULL OR first_seen <= last_seen)
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id      VARCHAR(20)   PRIMARY KEY,
    step                INTEGER       NOT NULL CHECK (step >= 0),
    event_time          TIMESTAMPTZ   NOT NULL,
    type_code           VARCHAR(10)   NOT NULL REFERENCES transaction_types (code),
    amount              NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    orig_account_id     VARCHAR(20)   NOT NULL REFERENCES accounts (account_id),
    dest_account_id     VARCHAR(20)   NOT NULL REFERENCES accounts (account_id),
    old_balance_orig    NUMERIC(16,2) NOT NULL DEFAULT 0,
    new_balance_orig    NUMERIC(16,2) NOT NULL DEFAULT 0,
    old_balance_dest    NUMERIC(16,2) NOT NULL DEFAULT 0,
    new_balance_dest    NUMERIC(16,2) NOT NULL DEFAULT 0,
    is_fraud            BOOLEAN       NOT NULL,
    is_flagged_fraud    BOOLEAN       NOT NULL DEFAULT FALSE,
    kafka_partition     INTEGER,
    kafka_offset        BIGINT,
    ingested_at         TIMESTAMPTZ,
    CONSTRAINT chk_distinct_accounts CHECK (orig_account_id <> dest_account_id)
);

CREATE INDEX IF NOT EXISTS idx_tx_orig       ON transactions (orig_account_id, event_time);
CREATE INDEX IF NOT EXISTS idx_tx_dest       ON transactions (dest_account_id, event_time);
CREATE INDEX IF NOT EXISTS idx_tx_event_time ON transactions (event_time);
CREATE INDEX IF NOT EXISTS idx_tx_type       ON transactions (type_code);

CREATE TABLE IF NOT EXISTS ml_models (
    model_id        SERIAL        PRIMARY KEY,
    model_name      VARCHAR(60)   NOT NULL,
    version         VARCHAR(30)   NOT NULL,
    algorithm       VARCHAR(60)   NOT NULL,
    hyperparameters TEXT,
    decision_threshold NUMERIC(6,5) NOT NULL CHECK (decision_threshold BETWEEN 0 AND 1),
    auc_roc         NUMERIC(6,5),
    auc_pr          NUMERIC(6,5),
    recall          NUMERIC(6,5),
    precision_      NUMERIC(6,5),
    f1              NUMERIC(6,5),
    training_seconds NUMERIC(10,2),
    model_uri       TEXT,
    is_active       BOOLEAN       NOT NULL DEFAULT FALSE,
    trained_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_model_version UNIQUE (model_name, version)
);

CREATE TABLE IF NOT EXISTS fraud_predictions (
    transaction_id  VARCHAR(20)  NOT NULL REFERENCES transactions (transaction_id) ON DELETE CASCADE,
    model_id        INTEGER      NOT NULL REFERENCES ml_models (model_id) ON DELETE CASCADE,
    risk_score      NUMERIC(6,5) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    predicted_fraud BOOLEAN      NOT NULL,
    scored_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (transaction_id, model_id)
);

CREATE INDEX IF NOT EXISTS idx_pred_score ON fraud_predictions (model_id, risk_score DESC);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id            BIGSERIAL     PRIMARY KEY,
    transaction_id      VARCHAR(20)   NOT NULL UNIQUE REFERENCES transactions (transaction_id) ON DELETE CASCADE,
    model_id            INTEGER       NOT NULL REFERENCES ml_models (model_id),
    risk_score          NUMERIC(6,5)  NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    risk_reasons        TEXT          NOT NULL,
    status              VARCHAR(20)   NOT NULL DEFAULT 'OUVERTE'
                        CHECK (status IN ('OUVERTE', 'EN_COURS', 'CONFIRMEE', 'REJETEE')),
    advisor_explanation TEXT,
    client_email        TEXT,
    llm_model           VARCHAR(80),
    generated_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alerts_score ON fraud_alerts (risk_score DESC);

CREATE OR REPLACE VIEW v_account_activity AS
SELECT a.account_id,
       a.account_type,
       COALESCE(o.n_out, 0)        AS n_tx_out,
       COALESCE(o.amount_out, 0)   AS amount_out,
       COALESCE(i.n_in, 0)         AS n_tx_in,
       COALESCE(i.amount_in, 0)    AS amount_in,
       COALESCE(o.fraud_out, 0) + COALESCE(i.fraud_in, 0) AS n_fraud_tx,
       a.first_seen,
       a.last_seen
FROM accounts a
LEFT JOIN (SELECT orig_account_id, COUNT(*) AS n_out, SUM(amount) AS amount_out,
                  SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_out
           FROM transactions GROUP BY orig_account_id) o ON o.orig_account_id = a.account_id
LEFT JOIN (SELECT dest_account_id, COUNT(*) AS n_in, SUM(amount) AS amount_in,
                  SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_in
           FROM transactions GROUP BY dest_account_id) i ON i.dest_account_id = a.account_id;

CREATE OR REPLACE VIEW v_alert_details AS
SELECT al.alert_id, al.transaction_id, al.risk_score, al.status, al.risk_reasons,
       t.event_time, t.type_code, tt.label AS type_label, t.amount,
       t.orig_account_id, t.dest_account_id, t.is_fraud AS ground_truth,
       m.model_name, m.version AS model_version,
       al.advisor_explanation, al.client_email, al.llm_model, al.generated_at
FROM fraud_alerts al
JOIN transactions t       ON t.transaction_id = al.transaction_id
JOIN transaction_types tt ON tt.code = t.type_code
JOIN ml_models m          ON m.model_id = al.model_id;

CREATE OR REPLACE VIEW v_daily_type_summary AS
SELECT date_trunc('day', event_time) AS day, type_code,
       COUNT(*) AS n_tx, SUM(amount) AS total_amount,
       SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS n_fraud
FROM transactions
GROUP BY 1, 2;
