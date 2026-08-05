# ============================================================
#  dupewatch - 検知結果の記録と通知
#
#  流れは dispatch() の 5 段階。
#    1. クールダウン集約（同じ人・同じルールの連発を 1 件にまとめる）
#    2. alerts/YYYY-MM-DD.jsonl へ追記
#    3. dupewatch_alert へ INSERT
#    4. shadow / dry-run ならここで終わり（RCON も Discord も絶対に送らない）
#    5. ゲーム内 OP 通知（RCON）と Discord webhook。どちらも severity>=2 のみ
#
#  ★ 監視が本体を止めてはいけない。外向きの送信は失敗しても例外を上げず、
#    警告ログに留める。
#  ★ RCON パスワードと webhook URL の値はログにも出力にも出さない。
# ============================================================

from __future__ import annotations

import json
import logging
import socket
import struct
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field, asdict
from datetime import date

from . import db
from .config import Config

log = logging.getLogger("dupewatch.notify")

# RCON パケット種別
RCON_TYPE_AUTH = 3
RCON_TYPE_COMMAND = 2
RCON_TYPE_RESPONSE = 0
RCON_TYPE_AUTH_RESPONSE = 2

DEFAULT_RCON_PORT = 25575

# ゲーム内へ流すコマンド。dupealert.sk が受ける
RCON_COMMAND = "dupealert"

# severity ごとの表示
SEVERITY_LABEL = {1: "INFO", 2: "WARN", 3: "ALERT"}
SEVERITY_COLOR = {1: 0x3498DB, 2: 0xE67E22, 3: 0xE74C3C}

# 通知を出す下限。1(INFO) は記録だけ
NOTIFY_MIN_SEVERITY = 2

# evidence が肥大したときの上限（JSON 文字列の長さ）
EVIDENCE_MAX_CHARS = 60000

# 列の長さ。はみ出したまま INSERT すると strict mode で落ちるので手前で詰める
_COLUMN_LIMITS = {"rule": 32, "player_uuid": 36, "player_name": 16, "server": 16,
                  "item_class": 48, "summary": 255}

COOLDOWN_STATE = "cooldown"


class RconError(RuntimeError):
    """RCON の接続・認証・応答に失敗したときに投げる。パスワードを含めないこと"""


@dataclass
class Alert:
    rule: str               # ルール ID（例 "r1_container_spike"）
    severity: int           # 1=INFO 2=WARN 3=ALERT
    player_uuid: str
    player_name: str
    server: str | None      # hub / main / sigen。特定できなければ None
    item_class: str         # 対象のアイテム種別（"diamond" など）
    delta: float            # 増加量
    window_sec: int         # 何秒の窓で見た値か
    summary: str            # 人が読む 1 行
    evidence: list | dict = field(default_factory=dict)   # 該当した生データ

    def to_dict(self) -> dict:
        return asdict(self)

    def label(self) -> str:
        return SEVERITY_LABEL.get(self.severity, str(self.severity))

    def line(self) -> str:
        """ゲーム内 / Discord / dry-run の共通の 1 行表現"""
        where = f"@{self.server}" if self.server else ""
        return (
            f"[{self.label()}] {self.player_name}{where} "
            f"{self.rule} {self.item_class} +{self.delta:g} / {self.window_sec}s"
        )


# ------------------------------------------------------------
#  入口
# ------------------------------------------------------------

def dispatch(alerts: list[Alert], cfg: Config) -> None:
    if not alerts:
        return

    fresh = _apply_cooldown(alerts, cfg)

    if cfg.dry_run:
        # DB にもファイルにも触らず、結果だけ見せる
        print(f"--- dupewatch dry-run: 検知 {len(alerts)} 件 / 新規 {len(fresh)} 件 ---")
        for alert in alerts:
            print(alert.line())
            print(f"    {alert.summary}")
        return

    if not fresh:
        return

    _append_jsonl(fresh, cfg)
    _insert_alerts(fresh, cfg)

    if cfg.shadow:
        # 影運用中。記録はするが外へは一切出さない
        log.info("shadow モードのため通知は送りません（新規 %d 件）", len(fresh))
        return

    notify = [a for a in fresh if a.severity >= NOTIFY_MIN_SEVERITY]
    if not notify:
        return

    _notify_rcon(notify, cfg)
    if cfg.discord_webhook_url:
        send_discord(cfg.discord_webhook_url, notify, cfg)


# ------------------------------------------------------------
#  1. クールダウン集約
# ------------------------------------------------------------

def _cooldown_key(alert: Alert) -> str:
    return f"{alert.player_uuid}|{alert.rule}"


def _apply_cooldown(alerts: list[Alert], cfg: Config) -> list[Alert]:
    """クールダウン内の再検知は既存行の occurrences を増やすだけにする"""
    state = db.load_state(COOLDOWN_STATE, cfg)
    now = time.time()
    fresh: list[Alert] = []
    bump_ids: list[int] = []

    for alert in alerts:
        key = _cooldown_key(alert)
        entry = state.get(key) or {}
        last = float(entry.get("ts") or 0)
        alert_id = entry.get("alert_id")
        if now - last < cfg.cooldown_sec and alert_id:
            bump_ids.append(int(alert_id))
            log.info("クールダウン内のため集約しました: %s", key)
            continue
        fresh.append(alert)
        # alert_id は INSERT 後に埋める。INSERT が失敗したら None のままになり、
        # 次回は集約せず新規として扱われる（存在しない行を加算しないため）
        state[key] = {"ts": now, "alert_id": None, "rule": alert.rule}

    if bump_ids and not cfg.dry_run:
        _bump_occurrences(bump_ids, cfg)

    _prune_cooldown(state, now, cfg)
    db.save_state(COOLDOWN_STATE, state, cfg)
    return fresh


def _bump_occurrences(ids: list[int], cfg: Config) -> None:
    ids_sql = ",".join(str(int(i)) for i in ids)
    try:
        db.execute(
            f"UPDATE dupewatch_alert SET occurrences = occurrences + 1 WHERE id IN ({ids_sql})",
            cfg, cfg.alert_db,
        )
    except db.DBError as exc:
        log.warning("occurrences の更新に失敗しました: %s", exc)


def _prune_cooldown(state: dict, now: float, cfg: Config) -> None:
    """古い項目を落として状態ファイルが際限なく育つのを防ぐ"""
    keep = max(cfg.cooldown_sec * 10, 86400)
    for key in [k for k, v in state.items() if now - float((v or {}).get("ts") or 0) > keep]:
        state.pop(key, None)


# ------------------------------------------------------------
#  2. jsonl 追記
# ------------------------------------------------------------

def _append_jsonl(alerts: list[Alert], cfg: Config) -> None:
    path = cfg.alert_dir / f"{date.today().isoformat()}.jsonl"
    try:
        cfg.alert_dir.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fp:
            for alert in alerts:
                record = alert.to_dict()
                record["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
                record["shadow"] = cfg.shadow
                fp.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    except OSError as exc:
        log.warning("jsonl への追記に失敗しました (%s): %s", path, exc)


# ------------------------------------------------------------
#  3. DB へ INSERT
# ------------------------------------------------------------

def _clip(value, column: str):
    if value is None:
        return None
    limit = _COLUMN_LIMITS.get(column)
    s = str(value)
    return s if limit is None or len(s) <= limit else s[:limit]


def _evidence_json(alert: Alert) -> str | None:
    if alert.evidence is None or alert.evidence == {} or alert.evidence == []:
        return None
    try:
        text = json.dumps(alert.evidence, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        text = json.dumps({"repr": repr(alert.evidence)[:EVIDENCE_MAX_CHARS]}, ensure_ascii=False)
    if len(text) > EVIDENCE_MAX_CHARS:
        # JSON 列に入れるので、切り詰めるときも JSON として成立する形にする
        text = json.dumps({"truncated": True, "head": text[:EVIDENCE_MAX_CHARS]}, ensure_ascii=False)
    return text


def _insert_alerts(alerts: list[Alert], cfg: Config) -> None:
    """1 件ずつ INSERT し、採番された id をクールダウン状態に控える。

    id はクールダウン中の集約（occurrences の加算）先になるので、
    INSERT と同じ接続で LAST_INSERT_ID() を取る必要がある。
    """
    state = db.load_state(COOLDOWN_STATE, cfg)
    changed = False

    for alert in alerts:
        sql = (
            "INSERT INTO dupewatch_alert "
            "(rule, severity, player_uuid, player_name, server, item_class, "
            " delta, window_sec, summary, evidence, shadow) VALUES ("
            f"{db.quote(_clip(alert.rule, 'rule'))},"
            f"{int(alert.severity)},"
            f"{db.quote(_clip(alert.player_uuid, 'player_uuid'))},"
            f"{db.quote(_clip(alert.player_name, 'player_name'))},"
            f"{db.quote(_clip(alert.server, 'server'))},"
            f"{db.quote(_clip(alert.item_class, 'item_class'))},"
            f"{float(alert.delta)!r},"
            f"{int(alert.window_sec)},"
            f"{db.quote(_clip(alert.summary, 'summary'))},"
            f"{db.quote(_evidence_json(alert))},"
            f"{1 if cfg.shadow else 0}"
            "); SELECT LAST_INSERT_ID();"
        )
        try:
            rows = db.query(sql, cfg, cfg.alert_db)
        except db.DBError as exc:
            log.error("アラートの INSERT に失敗しました (%s): %s", alert.rule, exc)
            continue
        if rows and rows[0] and rows[0][0]:
            state.setdefault(_cooldown_key(alert), {})["alert_id"] = int(rows[0][0])
            state[_cooldown_key(alert)].setdefault("ts", time.time())
            changed = True

    if changed:
        db.save_state(COOLDOWN_STATE, state, cfg)


# ------------------------------------------------------------
#  5-a. ゲーム内 OP 通知（RCON）
# ------------------------------------------------------------

def container_ip(uuid: str) -> str | None:
    """Wings のコンテナ（コンテナ名 = サーバー UUID）の IP を引く"""
    try:
        proc = subprocess.run(
            ["docker", "inspect", "-f",
             "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", uuid],
            capture_output=True, text=True, timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.warning("コンテナ IP の取得に失敗しました (%s): %s", uuid, exc)
        return None
    if proc.returncode != 0:
        log.warning("コンテナが見つかりません: %s", uuid)
        return None
    ip = (proc.stdout or "").strip()
    return ip or None


def read_properties(path) -> dict[str, str]:
    """server.properties を読む。値は秘匿を含むのでログに出さないこと"""
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        log.warning("server.properties を読めませんでした (%s): %s", path, exc)
        return values
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        key, _, value = s.partition("=")
        values[key.strip()] = value.strip()
    return values


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    buf = b""
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise RconError("RCON の接続が応答の途中で切れました")
        buf += chunk
    return buf


def _rcon_send(sock: socket.socket, request_id: int, ptype: int, payload: str) -> None:
    body = struct.pack("<ii", request_id, ptype) + payload.encode("ascii", "replace") + b"\x00\x00"
    sock.sendall(struct.pack("<i", len(body)) + body)


def _rcon_recv(sock: socket.socket) -> tuple[int, int, str]:
    (length,) = struct.unpack("<i", _recv_exact(sock, 4))
    if length < 10 or length > 4 * 1024 * 1024:
        raise RconError(f"RCON の応答長が不正です: {length}")
    body = _recv_exact(sock, length)
    request_id, ptype = struct.unpack("<ii", body[:8])
    payload = body[8:-2].decode("utf-8", "replace")
    return request_id, ptype, payload


def send_rcon(host: str, port: int, password: str, command: str, timeout: float = 5.0) -> str:
    """Minecraft の RCON を素で喋ってコマンドを 1 つ実行する。

    パケットは 全部リトルエンディアンで
      int32 length（これ以降のバイト数） / int32 request_id / int32 type /
      payload(ASCII, NUL 終端) / NUL
    type は 3=ログイン, 2=コマンド実行, 0=応答。
    ★ ログインに失敗するとサーバーは request_id に -1 を返す。必ず見ること。
    """
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)

        _rcon_send(sock, 1, RCON_TYPE_AUTH, password)
        # 認証応答の前に空の応答パケットが 1 つ来る実装があるので読み飛ばす
        for _ in range(3):
            request_id, ptype, _payload = _rcon_recv(sock)
            if ptype == RCON_TYPE_AUTH_RESPONSE:
                break
        else:
            raise RconError("RCON の認証応答が返りませんでした")

        if request_id == -1:
            raise RconError("RCON の認証に失敗しました（パスワード不一致）")

        _rcon_send(sock, 2, RCON_TYPE_COMMAND, command)
        response_id, _ptype, payload = _rcon_recv(sock)
        if response_id == -1:
            raise RconError("RCON がコマンドを拒否しました")
        return payload


def _notify_rcon(alerts: list[Alert], cfg: Config) -> None:
    """サーバーごとにまとめて 1 接続で流す。

    サーバーを特定できないアラートは全サーバーへ出す。プレイヤーは同時には
    1 つのサーバーにしか居ないので、受け取る OP から見れば重複しない。
    """
    per_server: dict[str, list[Alert]] = {name: [] for name in cfg.servers}
    for alert in alerts:
        targets = [alert.server] if alert.server in cfg.servers else list(cfg.servers)
        for name in targets:
            per_server[name].append(alert)

    for name, items in per_server.items():
        if not items:
            continue
        try:
            _notify_rcon_one(name, items, cfg)
        except (RconError, OSError) as exc:
            # 通知が飛ばなくても記録は済んでいる。監視自体は止めない
            log.warning("RCON 通知に失敗しました (%s): %s", name, exc)


def _notify_rcon_one(server: str, alerts: list[Alert], cfg: Config) -> None:
    uuid = cfg.servers[server]
    ip = container_ip(uuid)
    if not ip:
        raise RconError(f"{server} のコンテナ IP が引けませんでした")

    props = read_properties(cfg.volume_root / uuid / "server.properties")
    password = props.get("rcon.password") or ""
    if not password:
        raise RconError(f"{server} の server.properties に rcon.password がありません")
    if props.get("enable-rcon", "false").lower() != "true":
        raise RconError(f"{server} は RCON が無効です")
    try:
        port = int(props.get("rcon.port", DEFAULT_RCON_PORT))
    except ValueError:
        port = DEFAULT_RCON_PORT

    for alert in alerts:
        send_rcon(ip, port, password, f"{RCON_COMMAND} {alert.line()}")


# ------------------------------------------------------------
#  5-b. Discord webhook
# ------------------------------------------------------------

def send_discord(webhook_url: str, alerts: list[Alert], cfg: Config) -> None:
    """webhook へ embeds で投げる。1 リクエスト 10 件まで（Discord の上限）"""
    for i in range(0, len(alerts), 10):
        chunk = alerts[i:i + 10]
        payload = {
            "username": "dupewatch",
            "embeds": [
                {
                    "title": f"[{a.label()}] {a.rule}",
                    "description": a.summary[:2000],
                    "color": SEVERITY_COLOR.get(a.severity, 0x95A5A6),
                    "fields": [
                        {"name": "プレイヤー", "value": a.player_name or "-", "inline": True},
                        {"name": "サーバー", "value": a.server or "不明", "inline": True},
                        {"name": "アイテム", "value": a.item_class or "-", "inline": True},
                        {"name": "増加量", "value": f"{a.delta:g}", "inline": True},
                        {"name": "窓", "value": f"{a.window_sec}s", "inline": True},
                        {"name": "UUID", "value": a.player_uuid or "-", "inline": False},
                    ],
                }
                for a in chunk
            ],
        }
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            webhook_url, data=data,
            headers={"Content-Type": "application/json", "User-Agent": "dupewatch/1.0"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as resp:
                resp.read()
        except urllib.error.HTTPError as exc:
            # URL 自体が秘匿値なので、状態コードだけをログに残す
            log.warning("Discord への送信が拒否されました: HTTP %s", exc.code)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            log.warning("Discord への送信に失敗しました: %s", type(exc).__name__)
