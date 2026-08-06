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
--
--  この下に dupewatch-agent（Java）と共有する表が 5 本ある（合計 7 本）。
--  誰が書いて誰が読むかは、そちらの見出しに 1 行ずつ書いてある。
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
--  ここから下は dupewatch-agent（Java）と共有する 5 本の表。
--  ★ DDL を打つのは常にこのファイルだけ。プラグインは CREATE TABLE を打たない
--    （スキーマの正を 1 か所に置くため。SyncGuard は自分で DDL を打っていた）。
--
--  dupewatch_snapshot     入室 / 退出 / 転送の瞬間の持ち物。書く=エージェント、読む=エージェント（入室時の照合）と R6
--  dupewatch_session      段2（InventoryOpen/Close の差分）用。書く=誰も居ない、読む=誰も居ない（今は空のまま）
--  dupewatch_agent_health エージェント自身の健康状態。書く=エージェント、読む=人と R6（記録の欠けを潔白と読まないため）
--  dupewatch_flag         誰を制限しているか。書く=エージェント（source='agent'）と R6（source='r6'）、読む=エージェント（制限の判断）と人
--  dupewatch_switch       非常停止（--all）。書く=エージェントの /dupewatch disable --all だけ、読む=全台のエージェントが定期ポーリング
--
--  ★ 時刻は epoch ミリ秒（ts_ms BIGINT）が正。TIMESTAMP 列は人が読むためだけに
--    置いてあり、判定には使わない。JVM のタイムゾーンと MySQL の time_zone が
--    ずれていても差分計算が壊れないようにするため。
--    同じ罠は既に踏んでいる（README「時刻」の節: ExcellentEconomy の
--    operations.log は JST、ホストは UTC で 9 時間ずれる）。
--    ミリ秒精度が要るのは「転送先の読み込みが転送元の書き込みを追い越した」
--    という秒未満の前後関係を見るためで、そこを壁時計に頼ると判定が壊れる。
--
--  ★ dupewatch.py --purge はこの 5 本を消さない（RETENTION_DAYS に入れていない）。
--    dupewatch_snapshot だけは Java 側が prune-after-days で自分で消す。
--    残りは保持期間を決めるまで手動で消すこと。
-- ============================================================

CREATE TABLE IF NOT EXISTS dupewatch_snapshot (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  -- 撮った瞬間の epoch ミリ秒。判定はすべてこの列で行う
  ts_ms         BIGINT       NOT NULL,
  -- 人が SELECT したときに読むためだけの列。差分計算に使わない
  created_at    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  server        VARCHAR(16)  NOT NULL,
  player_uuid   CHAR(36)     NOT NULL,
  -- 撮った時点の名前。R6 はまずこの列を見る（無いときだけ CoreProtect の
  -- co_user から引き直す）。co_user は table-prefix がサーバーごとに違い、
  -- 引けないとアラートが UUID だけになるので、撮った側で残しておく
  player_name   VARCHAR(16)  NULL,
  -- join / join_late / quit / transfer / death / cmd_pre / cmd_post を小文字で入れる
  -- （Java の Cause enum を小文字にしたもの。R6 側も LOWER() で比較している）
  cause         VARCHAR(16)  NOT NULL,
  -- transfer のときの行き先サーバー名。それ以外は NULL
  to_server     VARCHAR(16)  NULL,
  -- 入室から撮影までの遅延（ミリ秒）。MySqlPlayerBridge の復元が終わる前に
  -- 撮った可能性があるかどうかを、あとから実測で判断するために残す
  after_ms      INT          NOT NULL DEFAULT 0,
  -- 撮った台の Minecraft のバージョン（"1.21.8"）。
  -- ★ ハッシュの材料である serializeAsBytes() の出力は DataVersion 依存なので、
  --   MC を更新すると過去の全ハッシュが比較不能になる。この列が無いと、更新後に
  --   「一致 -> 正常」の枝が全滅したまま静かに何も検知しない状態が続き、
  --   誰もその理由に気付けない。エージェントも R6 も、版が違う行どうしの
  --   比較は「不一致」ではなく「判断不能」に倒す
  mc_version    VARCHAR(16)  NULL,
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
  -- 人が読める持ち物の要約（"ダイヤ剣, 紙幣x7, ..."）。
  -- ★ evidence は BLOB で Python から読めない（下の注意）。この列が無いと
  --   アラートの本文に人が読めるものが 1 つも残らない。
  --   R6 はこれをそのままアラートに載せるので、MiniMessage のタグに
  --   なりうる山括弧は書き込む側で落としておくこと
  summary       VARCHAR(512) NULL,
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

-- ============================================================
--  誰を制限しているか。1 プレイヤー 1 行（PK が player_uuid）。
--
--  書く側が 2 つある:
--    エージェント  入室時の恒等判定（閾値なし）が MISMATCH で確定したとき source='agent'
--    R6            5 分ごとのバッチで巻き戻りを確定したとき         source='r6'
--
--  ★ source を持つ理由: プラグインが R6 の立てたフラグを自動解除してはいけない。
--    プラグインの WATCH 相（確定後 60 秒の見張り）は自分が立てた分、つまり
--    source='agent' の行だけを自動解除する。source='r6' の行は
--    /dupewatch clear <player> <理由> で人が理由を付けて解除する。
--
--  ★ 行は消さない。解除は active=0 にして released_* を残す。
--    行ごと消すと「複製の被疑者を解除したのか、誤検知を救済したのか」が
--    後から区別できなくなる。
-- ============================================================
CREATE TABLE IF NOT EXISTS dupewatch_flag (
  player_uuid         CHAR(36)     NOT NULL PRIMARY KEY,
  -- 人が SELECT したときに読むためだけの列。判定は flagged_at_ms で行う。
  -- 再フラグ（UPSERT）では更新されないので、最初に立った時刻が残る
  created_at          TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  -- 1 の間だけ制限が効く。0 は「解除済みだが記録として残っている」
  active              TINYINT(1)   NOT NULL DEFAULT 0,
  -- 1 なら記録だけで実際には制限しない（慣らし運転）。
  -- エージェント側は shadow の間 restricted() が常に false を返す契約
  shadow              TINYINT(1)   NOT NULL DEFAULT 0,
  -- 人が読む理由。誰が立てたかで文面が変わるので source と対で見ること
  reason              VARCHAR(255) NOT NULL DEFAULT '',
  -- 巻き戻り先（過去の一致した行）と、比較の基準にした最新の quit / transfer 行
  matched_snapshot_id BIGINT       NULL,
  latest_snapshot_id  BIGINT       NULL,
  flagged_server      VARCHAR(16)  NOT NULL DEFAULT '',
  flagged_at_ms       BIGINT       NOT NULL,
  -- 'agent' か 'r6' のどちらか。★ 既定値を置いていないのは、
  --   書く側が入れ忘れたら黙って片方に化けるのではなく、そこで失敗させるため
  source              VARCHAR(8)   NOT NULL,
  -- 解除の記録。理由は必須（/dupewatch clear は理由なしを受け付けない）
  released_by         VARCHAR(32)  NULL,
  released_at_ms      BIGINT       NULL,
  release_reason      VARCHAR(255) NULL,
  -- 「今誰を制限しているか」の一覧（Store.activeFlags）
  KEY idx_active (active, flagged_at_ms),
  KEY idx_source (source, active)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============================================================
--  非常停止（/dupewatch disable --all）。行は id=1 の 1 本だけ。
--
--  書くのはエージェントの --all の操作だけ。各台が switch-poll-seconds ごとに
--  読む。★ ポーリングした側がここへ書き戻さないこと（3 台が無限に往復する）。
--  R6 は読むだけ（止めているのに検知が続いても、通知の抑止は Python 側の
--  shadow / cooldown で行う）。
--
--  1 行だけにしているのは、評価経路に「どの行が最新か」の判断を挟まないため。
--  なお各台の即時停止は volatile boolean が正で、この表はその共有用。
-- ============================================================
CREATE TABLE IF NOT EXISTS dupewatch_switch (
  -- 常に 1。複数行を作らないこと
  id            TINYINT      NOT NULL PRIMARY KEY,
  disabled      TINYINT(1)   NOT NULL DEFAULT 0,
  changed_by    VARCHAR(32)  NOT NULL DEFAULT '',
  reason        VARCHAR(255) NOT NULL DEFAULT '',
  changed_at_ms BIGINT       NOT NULL DEFAULT 0,
  -- 人が SELECT したときに読むためだけの列
  changed_at    TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                             ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 初期行。行が無い状態と「停止していない」状態を読む側で区別させないために置く。
-- 2 回流しても増えない（PK 衝突を無視する）
INSERT IGNORE INTO dupewatch_switch (id, disabled, changed_by, reason, changed_at_ms)
VALUES (1, 0, 'schema', '初期行', 0);
