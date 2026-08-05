-- ============================================================
--  dupewatch のテーブル
--
--  適用は手動。config.env の DUPEWATCH_DB で指定した DB（既定 minecraft）に対して
--    docker exec -i minecraft-mysql mysql -u<user> -p <db> < schema.sql
--  のように流す。
--
--  dupewatch_alert   検知したもの 1 件 1 行（保持 90 日）
--  dupewatch_metrics 定点観測の値（保持 365 日）
--  どちらも dupewatch.py --purge で古い行が消える。
-- ============================================================

CREATE TABLE IF NOT EXISTS dupewatch_alert (
  id           BIGINT AUTO_INCREMENT PRIMARY KEY,
  created_at   TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  rule         VARCHAR(32)  NOT NULL,
  severity     TINYINT      NOT NULL,
  player_uuid  CHAR(36)     NOT NULL,
  player_name  VARCHAR(16)  NOT NULL,
  server       VARCHAR(16)  NULL,
  item_class   VARCHAR(48)  NOT NULL,
  delta        DOUBLE       NOT NULL,
  window_sec   INT          NOT NULL,
  summary      VARCHAR(255) NOT NULL,
  evidence     JSON         NULL,
  occurrences  INT          NOT NULL DEFAULT 1,
  shadow       TINYINT(1)   NOT NULL DEFAULT 0,
  KEY idx_player_time (player_uuid, created_at),
  KEY idx_time_sev (created_at, severity)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS dupewatch_metrics (
  taken_at TIMESTAMP NOT NULL,
  metric   VARCHAR(48) NOT NULL,
  value    DOUBLE NOT NULL,
  PRIMARY KEY (taken_at, metric)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
