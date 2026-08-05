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

-- ============================================================
--  ここから下は dupewatch-agent（段1）が書き込む表。
--  書くのは Java 側のプラグインだけで、Python 側は R6 が読むだけ。
--
--  dupewatch_snapshot     入室 / 退出 / 転送の瞬間の持ち物（R6 が読む）
--  dupewatch_session      段2用。段1では作るだけで空のまま
--  dupewatch_agent_health エージェント自身の健康状態
--
--  ★ 時刻は epoch ミリ秒（ts_ms BIGINT）が正。TIMESTAMP 列は人が読むためだけに
--    置いてあり、判定には使わない。JVM のタイムゾーンと MySQL の time_zone が
--    ずれていても差分計算が壊れないようにするため。
--    同じ罠は既に踏んでいる（README「時刻」の節: ExcellentEconomy の
--    operations.log は JST、ホストは UTC で 9 時間ずれる）。
--    ミリ秒精度が要るのは「転送先の読み込みが転送元の書き込みを追い越した」
--    という秒未満の前後関係を見るためで、そこを壁時計に頼ると判定が壊れる。
--
--  ★ dupewatch.py --purge はこの 3 本を消さない（RETENTION_DAYS に入れていない）。
--    保持期間を決めるまでは手動で消すこと。
-- ============================================================

CREATE TABLE IF NOT EXISTS dupewatch_snapshot (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  -- 撮った瞬間の epoch ミリ秒。判定はすべてこの列で行う
  ts_ms         BIGINT       NOT NULL,
  -- 人が SELECT したときに読むためだけの列。差分計算に使わない
  created_at    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  server        VARCHAR(16)  NOT NULL,
  player_uuid   CHAR(36)     NOT NULL,
  -- join / join_late / quit / transfer / death / cmd_pre / cmd_post を小文字で入れる
  -- （Java の Cause enum を小文字にしたもの。R6 側も LOWER() で比較している）
  cause         VARCHAR(16)  NOT NULL,
  -- transfer のときの行き先サーバー名。それ以外は NULL
  to_server     VARCHAR(16)  NULL,
  -- 入室から撮影までの遅延（ミリ秒）。MySqlPlayerBridge の復元が終わる前に
  -- 撮った可能性があるかどうかを、あとから実測で判断するために残す
  after_ms      INT          NOT NULL DEFAULT 0,
  -- 内容ハッシュ（MD5 16byte）。スロット順に依らないので整理整頓では変わらない
  inv_hash      BINARY(16)   NULL,
  ender_hash    BINARY(16)   NULL,
  -- エージェントが「直前はこれだったはず」と思っていた値。R6 は自分で
  -- 直前行を引き直すので判定には使わず、食い違いの確認用にだけ持つ
  prev_inv_hash BINARY(16)   NULL,
  -- 埋まっているスロット数。0 同士のハッシュ一致（空インベントリの偶然一致）を
  -- 判定から外すために要る
  slots_used    SMALLINT     NOT NULL DEFAULT 0,
  -- {"gem":12,"currency":95320} 監視クラスごとの数量
  classes       JSON         NULL,
  -- {"weapon:<uuid>":1,"note:<serial>":7} 識別子と個数の多重集合。
  -- note_serial はバッチ ID で同じ値が複数枚あるのが正常なので、個数を必ず持つ
  identities    JSON         NULL,
  -- ItemStack のシリアライズ。★ Python から SELECT しないこと。
  -- lib/db.py は docker exec 越しの mysql -B なのでバイナリが壊れる。
  -- 存在確認は LENGTH(evidence)、中身は Java 側の /dupewatch dump <id> で取る
  evidence      MEDIUMBLOB   NULL,
  ctx           JSON         NULL,
  -- R6 は「その人の直近の行」を時系列で引く
  KEY idx_player_time (player_uuid, ts_ms),
  -- 「過去に同じ持ち物だった瞬間」を探す（= 巻き戻り先の特定）
  KEY idx_player_hash (player_uuid, inv_hash),
  KEY idx_time (ts_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 段2（InventoryOpen/Close のセッション差分）で使う表。
-- 段1では誰も書き込まない。列は段2の実装時に増える可能性がある
CREATE TABLE IF NOT EXISTS dupewatch_session (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  opened_ts_ms  BIGINT       NOT NULL,
  closed_ts_ms  BIGINT       NULL,
  created_at    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  server        VARCHAR(16)  NOT NULL,
  player_uuid   CHAR(36)     NOT NULL,
  -- 開いた入れ物の種類（InventoryType 相当）と場所
  holder        VARCHAR(48)  NULL,
  location      VARCHAR(64)  NULL,
  -- 開いた瞬間と閉じた瞬間の持ち物のハッシュ
  before_hash   BINARY(16)   NULL,
  after_hash    BINARY(16)   NULL,
  -- クラスごとの増減
  delta         JSON         NULL,
  ctx           JSON         NULL,
  KEY idx_player_time (player_uuid, opened_ts_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- エージェントの健康状態。
-- ★「スナップショットの記録が無い = 潔白」と誤読させないための表。
--   キューを溢れさせて捨てた事実（dropped）が残っていれば、
--   その時間帯の記録が無いことを潔白の根拠にできないと分かる
CREATE TABLE IF NOT EXISTS dupewatch_agent_health (
  ts_ms        BIGINT       NOT NULL,
  server       VARCHAR(16)  NOT NULL,
  created_at   TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  queued       INT          NOT NULL DEFAULT 0,   -- 書き出し待ちの件数
  dropped      BIGINT       NOT NULL DEFAULT 0,   -- キューが溢れて捨てた累計
  db_errors    BIGINT       NOT NULL DEFAULT 0,   -- 書き込みに失敗した累計
  write_ms_p99 INT          NOT NULL DEFAULT 0,   -- 1 件の書き込みにかかった時間の p99
  PRIMARY KEY (server, ts_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
