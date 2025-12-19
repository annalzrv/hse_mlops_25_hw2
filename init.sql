-- Таблица для хранения результатов скоринга
CREATE TABLE IF NOT EXISTS scoring_results (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(255) UNIQUE NOT NULL,
    score FLOAT NOT NULL,
    fraud_flag INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Индексы для быстрого поиска
CREATE INDEX IF NOT EXISTS idx_fraud_flag ON scoring_results(fraud_flag);
CREATE INDEX IF NOT EXISTS idx_created_at ON scoring_results(created_at DESC);

-- Комментарии к таблице
COMMENT ON TABLE scoring_results IS 'Результаты ML скоринга транзакций на фрод';
COMMENT ON COLUMN scoring_results.transaction_id IS 'UUID транзакции из Kafka';
COMMENT ON COLUMN scoring_results.score IS 'Вероятность фрода (0.0 - 1.0)';
COMMENT ON COLUMN scoring_results.fraud_flag IS 'Флаг фрода: 1 если score > 0.98';

