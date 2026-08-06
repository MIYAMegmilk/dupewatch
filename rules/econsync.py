# ============================================================
#  dupewatch - R8 経済の同期基盤が生きているか
#
#  なぜこれが要るか（2026-08-06 の実障害）:
#    所持金がサーバー移動で巻き戻る障害が起きた。原因は 2 段構えで、
#    どちらも「動いているように見えて片肺」という無言の故障だった。
#
#      1. engine.yml の Sync_Interval が -1（同期無効）で、しかも 3 台とも
#         同じ ServerId だった（〜2026-08-05）。ServerId が同じだと、
#         有効にしても自分の書き込みと他サーバーの書き込みを区別できない
#
#      2. 有効化したあとも nightcore の CREATE TRIGGER が毎起動失敗していた。
#           You do not have the SUPER privilege and binary logging is enabled
#         その結果 excellenteconomy_users.last_updated_by が全行 'UNKNOWN' の
#         ままになり、同期クエリ
#           SELECT * FROM excellenteconomy_users
#           WHERE last_modified > ? AND last_updated_by != ?
#         の「自分が書いた行は除く」が効かなくなる。各サーバーが自分の書き込みまで
#         拾い直し、メモリ上の残高を古い値で塗り戻していた（1 日で 3,929 件）
#
#      → （内部ドキュメント）
#         2026-08-06-所持金がサーバー移動で消える原因（同期トリガの欠落）.md
#
#    2 つとも「エラーが出ずに静かに壊れている」型なので、誰も気づけなかった。
#    ここでは壊れていないことを毎回確かめ、確かめられなかったときも
#    黙らずに「確認不能」として記録する。
#
#  ★ 対象 DB は s2_Minecraft。dupewatch が普段使う minecraft とは別の DB で、
#    同じ minecraft-mysql コンテナの中にある。CoreProtect 用のユーザーには
#    s2_Minecraft の権限が無いことがあるので、資格情報は各サーバーの
#    plugins/ExcellentEconomy/engine.yml の Database.MySQL 節から解決する
#    （lib/config.py が CoreProtect の config.yml から拾っているのと同じ流儀）。
#  ★ 資格情報・ServerId・接続先の実値は、ログにもアラートにも evidence にも出さない。
#    ServerId は「同じか違うか」だけが要るので、A / B / C の記号に置き換えて扱う。
#  ★ 読み取り専用。トリガも engine.yml も直さない（直すのは人の仕事。
#    本文には直し方だけ書く）。状態も持たない。毎回その場で見る。
#  ★ ルール 1 つにつきアラートは 1 件にまとめる。notify のクールダウンは
#    (プレイヤー, ルール) 単位で畳むので、同じルールで複数件出すと
#    2 件目以降が occurrences の加算に化けて本文が消える。
# ============================================================

from __future__ import annotations

import logging
import os
import re
import sys
from dataclasses import replace
from pathlib import Path

from lib import config as config_mod
from lib import db
from lib.notify import Alert

log = logging.getLogger("dupewatch.econsync")

# ExcellentEconomy の設定。3 台それぞれのボリュームの中にある
ENGINE_YML_REL = "plugins/ExcellentEconomy/engine.yml"

# ルール ID。dupewatch_alert.rule は VARCHAR(32)
RULE_TRIGGER = "r8_sync_trigger_missing"     # トリガが欠けている（最悪）
RULE_STAMP = "r8_sync_stamp_unknown"         # トリガはあるが刻印されていない
RULE_CONFIG = "r8_sync_config"               # engine.yml の設定そのもの
RULE_BINLOG = "r8_binlog_trust_off"          # 作り直したときに自動修復できない
RULE_UNVERIFIED = "r8_sync_unverified"       # 確認できなかった（潔白ではない）

# プレイヤー単位のルールではないので、名前欄は固定の目印にする。
# ★ RCON へは ASCII で送られる（notify._rcon_send が encode("ascii","replace")）ので
#   日本語を入れると "?" に化ける。ここは ASCII のままにしておくこと
ACTOR_NAME = "econsync"

# 接続先の既定。engine.yml から読めたらそちらが優先
DEFAULT_ECON_DB = "s2_Minecraft"
DEFAULT_TABLE_PREFIX = "excellenteconomy"
USERS_TABLE_SUFFIX = "_users"

# 監視する列と、トリガが入っていないときの既定値（nightcore の DDL より）
MODIFIED_COLUMN = "last_modified"
STAMP_COLUMN = "last_updated_by"
UNKNOWN_STAMP = "UNKNOWN"

# nightcore の DataSynchronizer.addTable() が張るトリガ。この 2 本で 1 組
EXPECTED_TRIGGERS = ("BEFORE INSERT", "BEFORE UPDATE")

# 復旧手順。2026-08-06 に実際に流したファイルをそのまま案内する
FIX_SQL_PATH = "/root/fix_sync_trigger.sql"

# ------------------------------------------------------------
#  既定の閾値（config.env の THRESHOLD_R8_* で上書きできる）
# ------------------------------------------------------------
# 直近この秒数に更新された行だけを分母にする。
# ★ ここを外して全行を見てはいけない。トリガを入れた直後は古い行が
#   UNKNOWN のまま残る（2026-08-06 の修復直後で 1,119 行中 1,113 行）ので、
#   全行で割ると「直したのに鳴り続ける」ことになる
DEFAULT_R8_WINDOW_SEC = 3600.0
# 直近の更新のうち UNKNOWN がこの割合を超えたら警告
DEFAULT_R8_UNKNOWN_RATIO = 0.5
# 分母がこれ未満なら判定しない（深夜など、数行しか動いていない時間帯の揺れを拾わない）
DEFAULT_R8_MIN_ROWS = 20.0

# Sync_Interval がこれ以下なら「同期が止まっている」とみなす。
# nightcore は -1 を無効値として扱う。0 も走らないので同じ扱いにする
SYNC_INTERVAL_STOPPED = 0

# 識別子として受け付ける文字。表名・スキーマ名は engine.yml 由来なので、
# SQL に埋める前に必ずここを通す
_IDENT_RE = re.compile(r"^[A-Za-z0-9_$]+$")

# engine.yml の 1 行。YAML パーサは標準ライブラリに無いので、
# キーとインデントの深さだけを見る（lib/config.py が config.yml を
# 正規表現で読んでいるのと同じ割り切り）
_YAML_KEY_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_\-]*)\s*:\s*(.*)$")

# engine.yml から取り出すキー。これ以外は読まない（余計な値を持ち歩かないため）
_WANTED_KEYS = (
    "Database.Type",
    "Database.Sync_Interval",
    "Database.Table_Prefix",
    "Database.MySQL.ServerId",
    "Database.MySQL.Username",
    "Database.MySQL.Password",
    "Database.MySQL.Database",
)

# 値がそのまま漏れると困るキー。ログにも evidence にも出さない
_SECRET_KEYS = ("Database.MySQL.Username", "Database.MySQL.Password",
                "Database.MySQL.ServerId", "Database.MySQL.Database")


# ------------------------------------------------------------
#  config.env の読み直し
#
#  Config には文字列の追加項目を持てない（lib/config.py は他の担当）ので、
#  この規則だけで使う設定はここで読む。優先順は lib/config.py と同じ
#  （--config > DUPEWATCH_CONFIG > スクリプト隣 > base_dir）。
# ------------------------------------------------------------

_settings_cache: dict[str, str] | None = None


def _config_env_path(cfg) -> Path:
    argv = sys.argv[1:]
    for i, token in enumerate(argv):
        if token == "--config" and i + 1 < len(argv):
            return Path(argv[i + 1])
        if token.startswith("--config="):
            return Path(token.split("=", 1)[1])
    if os.environ.get("DUPEWATCH_CONFIG"):
        return Path(os.environ["DUPEWATCH_CONFIG"])
    here = Path(__file__).resolve().parent.parent / "config.env"
    if here.is_file():
        return here
    return cfg.base_dir / "config.env"


def _setting(cfg, key: str, default: str | None = None) -> str | None:
    """config.env / 環境変数から 1 項目引く。環境変数が優先"""
    global _settings_cache
    if key in os.environ:
        return os.environ[key] or default
    if _settings_cache is None:
        try:
            _settings_cache = config_mod.parse_env_file(_config_env_path(cfg))
        except OSError as exc:
            log.debug("config.env を読み直せませんでした: %s", exc)
            _settings_cache = {}
    return _settings_cache.get(key) or default


# ------------------------------------------------------------
#  engine.yml の読み取り
# ------------------------------------------------------------

def _unquote(value: str) -> str:
    """引用符だけを外す。

    lib/config.py の _strip_quotes は行末の ` #` をコメントとして落とすが、
    ここはパスワードを通すので中身を削らない。engine.yml は生成された YAML で
    行末コメントが付かない（コメントは必ず独立行）ことを実物で確認している。
    """
    v = value.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        return v[1:-1]
    return v


def _read_engine_yaml(path: Path) -> dict[str, str] | None:
    """engine.yml から必要なキーだけを取り出す。読めなければ None。

    実物の構造（2026-08-06 に本番 3 台で確認）:
        Database:
          Type: MySQL
          Sync_Interval: 3
          Table_Prefix: excellenteconomy
          MySQL:
            ServerId: <サーバーごとに固有>
            Username / Password / Host / Database / Options
    ★ MySQL 節の中にも Database: というキーがある（接続先 DB 名）ので、
      キー名だけで引くと最上位の Database: 節と混ざる。必ず階層で見ること。
    """
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        log.debug("engine.yml を読めませんでした (%s): %s", path, exc)
        return None

    values: dict[str, str] = {}
    stack: list[tuple[int, str]] = []      # (インデント幅, キー名)
    for raw in text.splitlines():
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        m = _YAML_KEY_RE.match(raw.strip())
        if not m:
            continue
        while stack and stack[-1][0] >= indent:
            stack.pop()
        key, value = m.group(1), m.group(2).strip()
        path_key = ".".join([k for _i, k in stack] + [key])
        if value == "":
            # 子を持つ節。ここから下は 1 段深い
            stack.append((indent, key))
            continue
        if path_key in _WANTED_KEYS:
            values[path_key] = _unquote(value)
    return values


def _load_engines(cfg) -> dict[str, dict[str, str]]:
    """3 台ぶんの engine.yml を読む。読めなかった台は入らない"""
    out: dict[str, dict[str, str]] = {}
    for server in sorted(cfg.servers):
        try:
            path = cfg.volume(server) / ENGINE_YML_REL
        except config_mod.ConfigError as exc:
            log.warning("%s のボリュームを解決できません: %s", server, exc)
            continue
        values = _read_engine_yaml(path)
        if values is None:
            log.warning("%s の engine.yml を読めませんでした（ExcellentEconomy 未導入か配置違い）",
                        server)
            continue
        out[server] = values
    return out


def _int_or_none(value: str | None) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _server_id_groups(engines: dict[str, dict[str, str]]) -> dict[str, str]:
    """ServerId を A / B / C の記号に置き換える。

    ★ 実値は秘匿扱いにして持ち回らない。ここで要るのは
      「3 台で同じか違うか」だけなので、記号で足りる。
    """
    labels: dict[str, str] = {}
    out: dict[str, str] = {}
    for server in sorted(engines):
        value = (engines[server].get("Database.MySQL.ServerId") or "").strip()
        if not value:
            out[server] = "未設定"
            continue
        if value not in labels:
            labels[value] = chr(ord("A") + len(labels))
        out[server] = labels[value]
    return out


# ------------------------------------------------------------
#  接続先の解決
# ------------------------------------------------------------

def _ident(name: str, what: str) -> str:
    """SQL に埋める識別子。engine.yml 由来なので必ず検査してから使う"""
    if not _IDENT_RE.match(name or ""):
        raise ValueError(f"{what}に使えない文字が含まれています")
    return f"`{name}`"


def _majority(values: list[str]) -> str | None:
    """3 台で一番多い値。食い違っていても止まらないように多数決で 1 つ選ぶ"""
    counted = [(values.count(v), v) for v in set(values) if v]
    if not counted:
        return None
    counted.sort(key=lambda kv: (-kv[0], kv[1]))
    return counted[0][1]


def _target(cfg, engines: dict[str, dict[str, str]]) -> tuple[str, str]:
    """(スキーマ名, ユーザー表名) を決める。config.env > engine.yml > 既定値"""
    schema = _setting(cfg, "ECONSYNC_DB") or _majority(
        [e.get("Database.MySQL.Database", "") for e in engines.values()]) or DEFAULT_ECON_DB
    prefix = _setting(cfg, "ECONSYNC_TABLE_PREFIX") or _majority(
        [e.get("Database.Table_Prefix", "") for e in engines.values()]) or DEFAULT_TABLE_PREFIX
    return schema, prefix + USERS_TABLE_SUFFIX


def _candidates(cfg, engines: dict[str, dict[str, str]]) -> list[tuple[str, object]]:
    """使う資格情報の候補を順に返す。[(表示用のラベル, Config), ...]

    1. config.env の ECONSYNC_MYSQL_USER / _PASSWORD
    2. 各サーバーの engine.yml の Database.MySQL（この利用者は s2_Minecraft に
       ALL PRIVILEGES を持つ。CoreProtect 用の利用者には権限が無いことがある）
    3. dupewatch が普段使っている資格情報（s2_Minecraft に SELECT を
       GRANT してある場合はこれで足りる）

    ★ ラベルには「どこから取ったか」しか入れない。利用者名も入れない。
    ★ Config は dataclass なので replace() で資格情報だけ差し替える。
      lib/db.py の _sanitize() は cfg.mysql_password を伏せ字にするので、
      差し替えた側のパスワードもログに出ない。
    """
    out: list[tuple[str, object]] = []
    seen: set[tuple[str, str]] = set()

    def add(label: str, user: str | None, password: str | None) -> None:
        if not user or not password or (user, password) in seen:
            return
        seen.add((user, password))
        out.append((label, replace(cfg, mysql_user=user, mysql_password=password)))

    add("config.env(ECONSYNC_MYSQL_*)",
        _setting(cfg, "ECONSYNC_MYSQL_USER"), _setting(cfg, "ECONSYNC_MYSQL_PASSWORD"))
    for server in sorted(engines):
        add(f"engine.yml({server})",
            engines[server].get("Database.MySQL.Username"),
            engines[server].get("Database.MySQL.Password"))
    add("dupewatch 既定", cfg.mysql_user, cfg.mysql_password)
    return out


def _pick(cfg, engines, schema: str, table: str):
    """対象の表を読める資格情報を 1 つ選ぶ。

    戻り値は (Config, ラベル)。どれでも読めなければ (None, 断念した理由)。

    権限の有無は「対象の表が見えるか」で確かめる。
    ★ lib/db.py は docker exec でコンテナ内の mysql を叩くので、接続は
      コンテナ内のソケット経由になる。GRANT が特定ホストに限定されていると
      engine.yml の利用者でも弾かれることがある。そのときは次の候補へ回す。
    """
    reason = "使える資格情報の候補がありません"
    for label, ecfg in _candidates(cfg, engines):
        sql = (
            "SELECT COUNT(*) FROM information_schema.tables"
            f" WHERE TABLE_SCHEMA = {db.quote(schema)} AND TABLE_NAME = {db.quote(table)}"
        )
        try:
            rows = db.query(sql, ecfg, schema)
        except db.DBError as exc:
            reason = f"{label} では {schema} に接続できません"
            log.info("R8: %s: %s", reason, exc)
            continue
        if rows and rows[0] and str(rows[0][0]) == "1":
            log.info("R8: %s の資格情報で %s.%s を確認します", label, schema, table)
            return ecfg, label
        reason = f"{label} からは {schema}.{table} が見えません"
        log.info("R8: %s", reason)
    return None, reason


# ------------------------------------------------------------
#  問い合わせ
# ------------------------------------------------------------

def _triggers(ecfg, schema: str, table: str) -> set[str]:
    """excellenteconomy_users に張られているトリガの種類。"BEFORE INSERT" 等

    ★ information_schema.triggers は TRIGGER 権限のある利用者にしか見えない。
      権限が足りないと「0 本」と区別が付かないので、ここで DBError を
      握りつぶさず、呼び出し側で確認不能として扱う。
    """
    sql = (
        "SELECT UPPER(CONCAT(ACTION_TIMING, ' ', EVENT_MANIPULATION))"
        " FROM information_schema.triggers"
        f" WHERE TRIGGER_SCHEMA = {db.quote(schema)}"
        f" AND EVENT_OBJECT_TABLE = {db.quote(table)}"
    )
    return {row[0].strip() for row in db.query(sql, ecfg, schema) if row and row[0]}


def _newest(ecfg, schema: str, table: str) -> str | None:
    """last_modified の最大値。表が空なら None"""
    sql = f"SELECT MAX({_ident(MODIFIED_COLUMN, '更新時刻の列名')}) FROM {_ident(table, '表名')}"
    rows = db.query(sql, ecfg, schema)
    if not rows or not rows[0] or rows[0][0] is None:
        return None
    return str(rows[0][0]).strip() or None


def _recent_predicate(newest: str, window_sec: int) -> str:
    """「直近 window_sec に更新された行」の条件式を作る。

    ★ 基準は壁時計ではなく表の最新値。ホストは UTC、コンテナは JST で 9 時間
      ずれるうえ、last_modified が DATETIME なのか epoch の数値なのかも
      環境で変わりうる。R5（rules/economy.py）が operations.log の最新時刻を
      基準にしているのと同じ理由で、ここも表の中だけで完結させる。
    ★ 型の判定は「float として読めるか」で行う。DATETIME の文字列
      （'2026-08-05 14:38:21.901837'）は float にならないので区別が付く。
    """
    try:
        value = float(newest)
    except ValueError:
        # DATETIME / TIMESTAMP。値をリテラルとして埋めて SQL 側で引く
        return f"{_ident(MODIFIED_COLUMN, '更新時刻の列名')} > {db.quote(newest)} - INTERVAL {int(window_sec)} SECOND"
    # 数値。ミリ秒か秒かは桁で見分ける（秒なら約 1.8e9、ミリ秒なら約 1.8e12）
    step = 1000 if value > 1e11 else 1
    floor = value - float(window_sec) * step
    return f"{_ident(MODIFIED_COLUMN, '更新時刻の列名')} > {floor!r}"


def _stamp_stats(ecfg, schema: str, table: str, predicate: str) -> tuple[int, int]:
    """(直近に更新された行数, そのうち刻印が UNKNOWN の行数)"""
    stamp = _ident(STAMP_COLUMN, "刻印の列名")
    sql = (
        f"SELECT COUNT(*), SUM(CASE WHEN {stamp} IS NULL OR {stamp} = {db.quote(UNKNOWN_STAMP)}"
        f" THEN 1 ELSE 0 END) FROM {_ident(table, '表名')} WHERE {predicate}"
    )
    rows = db.query(sql, ecfg, schema)
    if not rows or not rows[0]:
        return 0, 0
    total = _int_or_none(rows[0][0]) or 0
    unknown = _int_or_none(rows[0][1] if len(rows[0]) > 1 else None) or 0
    return total, unknown


def _binlog_trust(ecfg, schema: str) -> int | None:
    """log_bin_trust_function_creators。読めなければ None"""
    rows = db.query("SELECT @@GLOBAL.log_bin_trust_function_creators", ecfg, schema)
    if not rows or not rows[0]:
        return None
    return _int_or_none(rows[0][0])


# ------------------------------------------------------------
#  アラートの組み立て
# ------------------------------------------------------------

def _alert(rule: str, severity: int, item_class: str, delta: float,
           window_sec: int, summary: str, evidence: dict,
           server: str | None = None) -> Alert:
    """プレイヤーに紐づかないアラート。名前欄は固定の目印にする"""
    return Alert(
        rule=rule,
        severity=severity,
        player_uuid="",
        player_name=ACTOR_NAME,
        server=server,
        item_class=item_class,
        delta=delta,
        window_sec=window_sec,
        summary=summary,
        evidence=evidence,
    )


def _config_issues(engines: dict[str, dict[str, str]]) -> list[tuple[int, str]]:
    """engine.yml を突き合わせて問題を並べる。[(severity, 説明), ...]"""
    issues: list[tuple[int, str]] = []

    # --- Sync_Interval。-1 は nightcore の「同期を止める」値 ---
    stopped = []
    for server in sorted(engines):
        interval = _int_or_none(engines[server].get("Database.Sync_Interval"))
        if interval is None or interval <= SYNC_INTERVAL_STOPPED:
            stopped.append(server)
    if stopped:
        issues.append((3, f"Sync_Interval が同期停止の値です（{'/'.join(stopped)}）"))

    # --- ServerId。3 台で重複すると自他を区別できない ---
    groups = _server_id_groups(engines)
    unset = sorted(s for s, g in groups.items() if g == "未設定")
    if unset:
        issues.append((3, f"ServerId が未設定です（{'/'.join(unset)}）"))
    by_group: dict[str, list[str]] = {}
    for server, group in sorted(groups.items()):
        if group != "未設定":
            by_group.setdefault(group, []).append(server)
    shared = ["/".join(v) for v in by_group.values() if len(v) > 1]
    if shared:
        issues.append((3, f"ServerId が重複しています（{'、'.join(shared)}）"))

    # --- Type。MySQL 以外だとその台だけローカルの SQLite を見ることになる ---
    wrong = sorted(s for s in engines
                   if (engines[s].get("Database.Type") or "").strip().lower() != "mysql")
    if wrong:
        issues.append((2, f"Database.Type が MySQL ではありません（{'/'.join(wrong)}）"))

    # --- 接続先と表名。食い違うと 3 台が別々の表を見ることになる ---
    for key, what in (("Database.MySQL.Database", "接続先データベース名"),
                      ("Database.Table_Prefix", "Table_Prefix")):
        seen = {(engines[s].get(key) or "").strip() for s in engines}
        if len(seen) > 1:
            issues.append((3, f"{what}が 3 台で食い違っています"))

    return issues


def _public(engines: dict[str, dict[str, str]]) -> dict:
    """evidence に載せる形。★ 秘匿値は記号と真偽値に落とす"""
    groups = _server_id_groups(engines)
    return {
        server: {
            "type": engines[server].get("Database.Type"),
            "sync_interval": _int_or_none(engines[server].get("Database.Sync_Interval")),
            # 実値ではなく「同じ ServerId のグループ」だけを載せる
            "server_id_group": groups.get(server),
            "has_credentials": bool(engines[server].get("Database.MySQL.Username")
                                    and engines[server].get("Database.MySQL.Password")),
        }
        for server in sorted(engines)
    }


# ------------------------------------------------------------
#  本体
# ------------------------------------------------------------

def rule_economy_sync_health(cfg) -> list[Alert]:
    """R8。ExcellentEconomy / nightcore の同期基盤が生きているかを見る。

    見るもの:
      1. excellenteconomy_users の BEFORE INSERT / BEFORE UPDATE トリガが 2 本あるか
      2. 直近に更新された行の last_updated_by が UNKNOWN のままでないか
      3. 3 台の engine.yml（Sync_Interval / ServerId / Type / 接続先）
      4. log_bin_trust_function_creators（表を作り直したとき自動で直せるか）

    状態は持たない。毎回その場で見て、確認できなかったら確認不能として記録する。
    """
    window_sec = max(int(cfg.threshold("r8.window_sec", DEFAULT_R8_WINDOW_SEC)), 60)
    ratio_limit = float(cfg.threshold("r8.unknown_ratio", DEFAULT_R8_UNKNOWN_RATIO))
    min_rows = int(cfg.threshold("r8.min_rows", DEFAULT_R8_MIN_ROWS))

    engines = _load_engines(cfg)
    if not engines:
        # ExcellentEconomy が 1 台にも入っていない。開発機など、そもそも
        # 監視対象が無い環境で毎回鳴らしても意味が無いのでログだけにする
        log.info("R8: engine.yml が 1 つも読めないので確認しません")
        return []

    alerts: list[Alert] = []

    # --- 3. 設定そのもの（DB に触れなくても見られるので先にやる）---
    issues = _config_issues(engines)
    if issues:
        severity = max(level for level, _text in issues)
        text = " / ".join(t for _level, t in issues)
        alerts.append(_alert(
            RULE_CONFIG, severity, "config", float(len(issues)), 0,
            summary=(
                f"経済同期の設定に問題があります: {text}。"
                "この状態では所持金がサーバー間で巻き戻ります"
            )[:250],
            evidence={
                "verdict": "config",
                "issues": [{"severity": lv, "text": t} for lv, t in issues],
                "servers": _public(engines),
                "note": (
                    "Sync_Interval: -1 は同期の停止。ServerId が 3 台で同じだと "
                    "自分の書き込みと他サーバーの書き込みを区別できない。"
                    "2026-08-05 以前は実際にその設定だった。"
                    "★ 値そのものはここには載せていない（engine.yml を直接見ること）"
                ),
            },
        ))

    schema, table = _target(cfg, engines)
    try:
        _ident(schema, "スキーマ名")
        _ident(table, "表名")
    except ValueError as exc:
        log.error("R8: 接続先の識別子が不正です: %s", exc)
        return alerts + [_unverified(f"接続先の識別子が不正です（{exc}）", window_sec)]

    ecfg, label = _pick(cfg, engines, schema, table)
    if ecfg is None:
        # ★ 読めなかったことを「異常なし」と取り違えない。
        #   2026-08-06 の障害は、まさに誰も見ていなかったことが原因だった
        return alerts + [_unverified(label, window_sec, schema=schema, table=table)]

    # --- 1. トリガの存在 ---
    try:
        found = _triggers(ecfg, schema, table)
    except db.DBError as exc:
        log.warning("R8: トリガを確認できませんでした: %s", exc)
        return alerts + [_unverified("information_schema.triggers を読めませんでした",
                                     window_sec, schema=schema, table=table)]

    missing = [t for t in EXPECTED_TRIGGERS if t not in found]
    if missing:
        alerts.append(_alert(
            RULE_TRIGGER, 3, "trigger", float(len(missing)), 0,
            summary=(
                f"{table} の同期トリガが {len(EXPECTED_TRIGGERS) - len(missing)}/"
                f"{len(EXPECTED_TRIGGERS)} 本しかありません（欠落: {', '.join(missing)}）。"
                f"この状態では残高が巻き戻る。{FIX_SQL_PATH} を流すこと"
            )[:250],
            evidence={
                "verdict": "trigger_missing",
                "schema": schema,
                "table": table,
                "expected": list(EXPECTED_TRIGGERS),
                "found": sorted(found),
                "missing": missing,
                "credentials_from": label,
                "fix": (
                    f"docker exec -i minecraft-mysql sh -c 'mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\"'"
                    f" < {FIX_SQL_PATH}"
                ),
                "note": (
                    "トリガが無いと last_updated_by が全行 'UNKNOWN' になり、同期クエリの "
                    "\"last_updated_by != 自分の ServerId\" が常に真になる。"
                    "各サーバーが自分の書き込みまで拾い直してメモリ上の残高を塗り戻すため、"
                    "所持金がサーバー移動で巻き戻る。列を 1 つ埋めるだけの BEFORE トリガなので "
                    "作成に再起動は要らない（2026-08-06 に実施済み）"
                ),
            },
        ))

    # --- 2. 刻印が効いているか ---
    # ★ トリガが欠けているときは当然 100% UNKNOWN になる。同じことを 2 件
    #   鳴らしても判断の役に立たないので、トリガが揃っているときだけ見る
    if not missing:
        alerts.extend(_stamp_alerts(ecfg, schema, table, label,
                                    window_sec, ratio_limit, min_rows))

    # --- 4. log_bin_trust_function_creators（情報として出す）---
    try:
        trust = _binlog_trust(ecfg, schema)
    except db.DBError as exc:
        log.debug("R8: log_bin_trust_function_creators を読めませんでした: %s", exc)
        trust = None
    if trust == 0:
        alerts.append(_alert(
            RULE_BINLOG, 1, "mysql", 0.0, 0,
            summary=(
                "log_bin_trust_function_creators が 0 です。表を作り直すと "
                "CREATE TRIGGER が SUPER 権限不足で失敗し、同期が黙って片肺に戻ります"
            )[:250],
            evidence={
                "verdict": "binlog_trust_off",
                "log_bin_trust_function_creators": trust,
                "credentials_from": label,
                "note": (
                    "2026-08-06 の障害そのもの。ExcellentEconomy の利用者に SUPER が無く、"
                    "log_bin が有効なため CREATE TRIGGER が毎起動失敗していた。"
                    "同日 SET PERSIST log_bin_trust_function_creators = 1 を入れて復旧している。"
                    "0 に戻っているなら、次に表を作り直したとき自動では直らない"
                ),
            },
        ))

    if cfg.dry_run:
        # --dry-run では SELECT しか流れない。見た結果をその場で見せる
        print(f"--- R8 経済同期の健全性 dry-run: {schema}.{table}"
              f" / 資格情報 {label}"
              f" / トリガ {sorted(found)}"
              f" / 設定の問題 {len(issues)} 件"
              f" / log_bin_trust_function_creators {trust} ---")

    return alerts


def _stamp_alerts(ecfg, schema: str, table: str, label: str,
                  window_sec: int, ratio_limit: float, min_rows: int) -> list[Alert]:
    """直近に更新された行のうち、刻印が UNKNOWN のままの割合を見る"""
    try:
        newest = _newest(ecfg, schema, table)
        if newest is None:
            log.info("R8: %s が空なので刻印は確認しません", table)
            return []
        total, unknown = _stamp_stats(ecfg, schema, table,
                                      _recent_predicate(newest, window_sec))
    except (db.DBError, ValueError) as exc:
        log.warning("R8: 刻印を確認できませんでした: %s", exc)
        return [_unverified("last_updated_by の集計に失敗しました", window_sec,
                            schema=schema, table=table)]

    if total < min_rows:
        # 分母が小さいと割合が跳ねる。静かな時間帯に鳴らさない
        log.info("R8: 直近 %d 秒の更新が %d 行（下限 %d）なので刻印は判定しません",
                 window_sec, total, min_rows)
        return []

    ratio = unknown / total
    if ratio <= ratio_limit:
        log.info("R8: 直近 %d 秒の更新 %d 行のうち UNKNOWN %d 行（%.1f%%）",
                 window_sec, total, unknown, ratio * 100)
        return []

    return [_alert(
        RULE_STAMP, 2, "stamp", float(unknown), window_sec,
        summary=(
            f"直近 {window_sec} 秒に更新された {total} 行のうち {unknown} 行"
            f"（{ratio * 100:.0f}%）の {STAMP_COLUMN} が {UNKNOWN_STAMP} のままです。"
            "トリガはありますが ServerId が刻まれていません"
        )[:250],
        evidence={
            "verdict": "stamp_unknown",
            "schema": schema,
            "table": table,
            "window_sec": window_sec,
            "rows": total,
            "unknown": unknown,
            "ratio": round(ratio, 4),
            "threshold": ratio_limit,
            "credentials_from": label,
            "note": (
                "トリガの本文は SET NEW.last_updated_by = IFNULL(@server_instance_id, 'UNKNOWN')。"
                "刻印が UNKNOWN のままということは、接続時に @server_instance_id が "
                "設定されていない疑いがある（engine.yml の ServerId 未設定、または "
                "接続初期化が走っていない）。分母は直近の更新だけなので、"
                "トリガを入れた直後に残る古い UNKNOWN 行はここには入らない"
            ),
        },
    )]


def _unverified(reason: str, window_sec: int,
                schema: str | None = None, table: str | None = None) -> Alert:
    """確認できなかったときの記録（severity 1）。

    ★ 潔白ではなく確認不能。2026-08-06 の障害は「誰も見ていなかった」ことが
      最大の問題だったので、見られなかったこと自体を残す。
    """
    return _alert(
        RULE_UNVERIFIED, 1, "econsync", 0.0, window_sec,
        summary=(
            f"経済同期の健全性を確認できませんでした（{reason}）。"
            "異常なしではなく確認不能です"
        )[:250],
        evidence={
            "verdict": "unverified",
            "reason": reason,
            "schema": schema,
            "table": table,
            "note": (
                "s2_Minecraft は CoreProtect 用の利用者から見えないことがある。"
                "config.env の ECONSYNC_MYSQL_USER / ECONSYNC_MYSQL_PASSWORD を書くか、"
                "GRANT SELECT, TRIGGER ON s2_Minecraft.* を 1 回実行すること。"
                "★ information_schema.triggers は TRIGGER 権限が無いと空に見えるので、"
                "権限不足を「トリガ 0 本」と読み違えないようここで分けている"
            ),
        },
    )
