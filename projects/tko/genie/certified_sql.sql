-- ============================================================
-- TKO Fraud Investigation — Certified SQL KPIs
-- Genie Space ID: 01f118bf83ef1ab6abc1da21f1bb1554
-- Schema: test_harness_catalog.tko
-- ============================================================

-- ------------------------------------------------------------
-- KPI 1: False Positive Ratio (FPR)
-- % of all flagged transactions (non-GREEN) that are wire_risk
-- but no account_takeover (likely legitimate wires caught by rules)
-- ------------------------------------------------------------
SELECT
  COUNT(*)                                                          AS total_transactions,
  COUNT_IF(risk_label != 'GREEN')                                   AS flagged_count,
  COUNT_IF(wire_risk_flag AND NOT account_takeover_flag)            AS likely_false_positives,
  ROUND(
    COUNT_IF(wire_risk_flag AND NOT account_takeover_flag) * 100.0
    / NULLIF(COUNT_IF(risk_label != 'GREEN'), 0), 2
  )                                                                 AS false_positive_ratio_pct
FROM test_harness_catalog.tko.silver_session_risk;


-- ------------------------------------------------------------
-- KPI 2: Account Takeover Rate
-- % of unique users with an impossible_travel_flag or mfa_change_flag login
-- ------------------------------------------------------------
SELECT
  COUNT(DISTINCT user_id)                                           AS total_users,
  COUNT(DISTINCT user_id) FILTER (
    WHERE impossible_travel_flag = true OR mfa_change_flag = true
  )                                                                 AS suspicious_users,
  ROUND(
    COUNT(DISTINCT user_id) FILTER (
      WHERE impossible_travel_flag = true OR mfa_change_flag = true
    ) * 100.0 / NULLIF(COUNT(DISTINCT user_id), 0), 2
  )                                                                 AS account_takeover_rate_pct
FROM test_harness_catalog.tko.silver_login_events;


-- ------------------------------------------------------------
-- KPI 3: Risk Distribution
-- Breakdown of transactions by risk label
-- ------------------------------------------------------------
SELECT
  risk_label,
  automated_action,
  COUNT(*)                                                          AS transaction_count,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)               AS pct_of_total,
  ROUND(AVG(risk_score), 3)                                         AS avg_risk_score
FROM test_harness_catalog.tko.silver_session_risk
GROUP BY risk_label, automated_action
ORDER BY avg_risk_score DESC;


-- ------------------------------------------------------------
-- KPI 4: Wire transfers > $10k with recent MFA change
-- Core account-takeover detection query
-- ------------------------------------------------------------
SELECT
  sr.transaction_id,
  sr.user_id,
  sr.amount,
  sr.tx_ts                                                          AS transaction_time,
  sr.risk_score,
  sr.risk_label,
  sr.automated_action,
  le.timestamp                                                       AS mfa_change_time,
  le.ip_address                                                      AS suspicious_ip,
  le.distance_from_prev_miles,
  le.minutes_since_prev_login
FROM test_harness_catalog.tko.silver_session_risk sr
JOIN test_harness_catalog.tko.silver_login_events le
  ON sr.user_id = le.user_id
WHERE sr.amount > 10000
  AND sr.transaction_type = 'wire'
  AND le.mfa_change_flag = true
  AND le.timestamp >= sr.tx_ts - INTERVAL 24 HOURS
  AND le.timestamp <= sr.tx_ts
ORDER BY sr.risk_score DESC;


-- ------------------------------------------------------------
-- KPI 5: Impossible Travel Events (last 24 hours by scored_at)
-- ------------------------------------------------------------
SELECT
  le.user_id,
  le.timestamp                                                       AS login_time,
  le.ip_address,
  le.geolocation_lat,
  le.geolocation_lon,
  le.distance_from_prev_miles,
  le.minutes_since_prev_login,
  le.mfa_change_flag
FROM test_harness_catalog.tko.silver_login_events le
WHERE le.impossible_travel_flag = true
  AND le.timestamp >= CURRENT_TIMESTAMP - INTERVAL 24 HOURS
ORDER BY le.distance_from_prev_miles DESC;


-- ------------------------------------------------------------
-- KPI 6: Top 20 Highest-Risk Transactions
-- ------------------------------------------------------------
SELECT
  transaction_id,
  user_id,
  amount,
  transaction_type,
  channel,
  tx_ts,
  risk_score,
  risk_label,
  automated_action,
  account_takeover_flag,
  wire_risk_flag,
  impossible_travel_flag
FROM test_harness_catalog.tko.silver_session_risk
ORDER BY risk_score DESC
LIMIT 20;


-- ------------------------------------------------------------
-- KPI 7: Users with BOTH impossible travel AND high-value wire
-- Most dangerous combined signal
-- ------------------------------------------------------------
SELECT
  sr.user_id,
  COUNT(DISTINCT sr.transaction_id)                                  AS wire_count,
  SUM(sr.amount)                                                     AS total_wire_amount,
  MAX(sr.risk_score)                                                 AS max_risk_score,
  COUNT(DISTINCT le.log_id) FILTER (WHERE le.impossible_travel_flag) AS travel_anomalies
FROM test_harness_catalog.tko.silver_session_risk sr
JOIN test_harness_catalog.tko.silver_login_events le
  ON sr.user_id = le.user_id
WHERE sr.amount > 10000
  AND sr.transaction_type = 'wire'
  AND le.impossible_travel_flag = true
GROUP BY sr.user_id
ORDER BY max_risk_score DESC, total_wire_amount DESC;
