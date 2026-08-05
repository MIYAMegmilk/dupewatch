# ============================================================
#  dupewatch - 経済のルール
#
#  R4 rule_money_velocity   所持金の増え方が速すぎる人を拾う
#  R5 record_money_supply   マネーサプライの定点観測（アラートは出さない）
#
#  ★ 残高そのものは DB から読めない。
#    player_data_money は 0 行（vaultEconomy: false）で使えず、
#    ExcellentEconomy の残高が入っている s2_Minecraft には minecraft ユーザーの
#    権限が無い。よってここでは全部 operations.log の解析でやる。
#
#  ★ operations.log は ExcellentEconomy が全取引を平文 1 行ずつ書いているもの。
#    <volume>/plugins/ExcellentEconomy/operations.log に hub/main/sigen の 3 台ぶん。
#    2026-08-05 に実物を読んで確認した形式:
#
#      [05/08/2026 13:43:03] [money] Vault Eco - Domoney gave Ð560.3 to Wander029. New balance: Ð13,997.29
#      [05/08/2026 22:55:30] [money] Vault Eco - Domoney took Ð1,000 from 6qx7l's balance. New balance: Ð16,677.4
#      [28/06/2026 21:09:03] [money] dombm_22 paid Ð500 to puku_931. New balances: Ð500 and Ð1,500.
#      [13/07/2026 23:06:37] [money] dombm_22 set dombm_22's balance to Ð10,000. New balance: Ð10,000
#      [28/06/2026 21:07:41] [coins] dombm_22 reset dombm_22's balance of Coins to 0⛂.
#
#    - 日付は DD/MM/YYYY。ホストは UTC だがログはコンテナの JST で書かれている
#      （実測: ホスト 13:58 UTC のときログの最終行が 22:55）。
#      ★ なのでログの時刻は「差分」にしか使わない。壁時計と突き合わせない
#    - 文字コードは UTF-8（Ð は c3 90）。改行は古い行が CRLF、新しい行が LF
#    - 通貨は money（Ð）と coins（⛂）の 2 種類。既定では money だけを見る
#    - 数値には桁区切りのカンマが入る
#
#  ★ 読み取り専用。operations.log には絶対に書き込まない。
# ============================================================

from __future__ import annotations

import logging
import re
import time
from datetime import datetime

from lib import db
from lib.notify import Alert

log = logging.getLogger("dupewatch.economy")

STATE_NAME = "economy"

# 監視対象の通貨タグ。coins は補助通貨なので既定では見ない
WATCHED_CURRENCIES = ("money",)

# operations.log の相対パス
OPERATIONS_LOG_REL = "plugins/ExcellentEconomy/operations.log"

# ------------------------------------------------------------
#  既定の閾値（config.env の THRESHOLD_R4_* / THRESHOLD_R5_* で上書きできる）
# ------------------------------------------------------------
DEFAULT_R4_GAIN_PER_MIN = 100000.0   # 1 分あたりの増加額がこれを超えたら拾う
DEFAULT_R4_MIN_GAIN = 50000.0        # 総額がこれ未満なら見ない（少額の連打を無視）
DEFAULT_R4_MIN_SPAN_SEC = 60.0       # 秒単位の瞬間風速で割らないための下限
DEFAULT_R4_ALERT_FACTOR = 3.0        # 閾値の何倍で severity を 2 → 3 に上げるか
DEFAULT_R4_MAX_BYTES = 32 * 1024 * 1024   # 1 回の追い読みの上限
DEFAULT_R4_EVIDENCE_LINES = 40       # 証拠として持ち帰る生の行数

DEFAULT_R5_MAX_BYTES = 128 * 1024 * 1024  # 全走査の上限。超えたら末尾だけ見る
DEFAULT_R5_RECENT_SEC = 86400        # 「直近」の幅（24 時間）

# ------------------------------------------------------------
#  行の解析
# ------------------------------------------------------------
_RE_LINE = re.compile(
    r"^\[(?P<ts>\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2})\]\s+"
    r"\[(?P<currency>[^\]]+)\]\s+(?P<body>.*)$"
)

# <actor> gave <amt> to <target>. New balance: <bal>
_RE_GAVE = re.compile(
    r"^(?P<actor>.+?) gave (?P<amount>\S+) to (?P<target>.+?)\."
    r" New balance: (?P<balance>\S+)$"
)
# <actor> took <amt> from <target>'s balance. New balance: <bal>
_RE_TOOK = re.compile(
    r"^(?P<actor>.+?) took (?P<amount>\S+) from (?P<target>.+?)'s balance\."
    r" New balance: (?P<balance>\S+)$"
)
# <actor> paid <amt> to <target>. New balances: <actor 側> and <target 側>.
_RE_PAID = re.compile(
    r"^(?P<actor>.+?) paid (?P<amount>\S+) to (?P<target>.+?)\."
    r" New balances: (?P<actor_balance>\S+) and (?P<target_balance>\S+?)\.?$"
)
# <actor> set <target>'s balance to <amt>. New balance: <bal>
_RE_SET = re.compile(
    r"^(?P<actor>.+?) set (?P<target>.+?)'s balance to (?P<amount>\S+)\."
    r" New balance: (?P<balance>\S+)$"
)
# <actor> reset <target>'s balance of <通貨名> to <amt>.
_RE_RESET = re.compile(
    r"^(?P<actor>.+?) reset (?P<target>.+?)'s balance of (?P<currency>.+?)"
    r" to (?P<amount>\S+?)\.?$"
)

# 通貨記号（Ð / ⛂）は数値の前後どちらにも付く。数字とカンマと小数点だけ残す
_RE_NUMBER = re.compile(r"-?\d[\d,]*(?:\.\d+)?")

_LOG_TS_FORMAT = "%d/%m/%Y %H:%M:%S"


def _amount(token: str) -> float | None:
    """"Ð1,000" / "500⛂" / "Ð13,997.29" から数値だけ取り出す"""
    if not token:
        return None
    m = _RE_NUMBER.search(token)
    if not m:
        return None
    try:
        return float(m.group(0).replace(",", ""))
    except ValueError:
        return None


def _timestamp(token: str) -> float | None:
    """ログの時刻を epoch 風の秒に直す。

    ★ ログはコンテナのローカル時刻（JST）、ホストは UTC なので、
      ここで得た値を time.time() と直接比べてはいけない。差分だけに使う。
    """
    try:
        return datetime.strptime(token, _LOG_TS_FORMAT).timestamp()
    except (ValueError, OverflowError):
        return None


def parse_line(line: str) -> dict | None:
    """operations.log の 1 行を解析する。解釈できなければ None。

    返す辞書:
        ts        ログ内の時刻（秒。差分専用）
        currency  money / coins
        kind      gave / took / paid / set / reset
        target    残高が変わったプレイヤー
        actor     操作した側（Vault 経由なら "Vault Eco - Domoney"）
        delta     target の増減。符号つき。set/reset は None（差分が分からない）
        balances  {プレイヤー名: 操作後の残高}
        raw       元の 1 行
    """
    text = (line or "").rstrip("\r\n").strip()
    if not text:
        return None
    head = _RE_LINE.match(text)
    if not head:
        return None

    ts = _timestamp(head.group("ts"))
    currency = head.group("currency").strip().lower()
    body = head.group("body").strip()

    base = {"ts": ts, "currency": currency, "raw": text}

    m = _RE_GAVE.match(body)
    if m:
        amount = _amount(m.group("amount"))
        balance = _amount(m.group("balance"))
        target = m.group("target").strip()
        return {**base, "kind": "gave", "actor": m.group("actor").strip(),
                "target": target, "delta": amount,
                "balances": {target: balance} if balance is not None else {}}

    m = _RE_TOOK.match(body)
    if m:
        amount = _amount(m.group("amount"))
        balance = _amount(m.group("balance"))
        target = m.group("target").strip()
        return {**base, "kind": "took", "actor": m.group("actor").strip(),
                "target": target,
                "delta": (-amount) if amount is not None else None,
                "balances": {target: balance} if balance is not None else {}}

    m = _RE_PAID.match(body)
    if m:
        amount = _amount(m.group("amount"))
        actor = m.group("actor").strip()
        target = m.group("target").strip()
        balances = {}
        actor_balance = _amount(m.group("actor_balance"))
        target_balance = _amount(m.group("target_balance"))
        if actor_balance is not None:
            balances[actor] = actor_balance
        if target_balance is not None:
            balances[target] = target_balance
        # 送金なので総量は増えない。target 側だけ + として扱う
        return {**base, "kind": "paid", "actor": actor, "target": target,
                "delta": amount, "balances": balances}

    m = _RE_SET.match(body)
    if m:
        balance = _amount(m.group("balance"))
        target = m.group("target").strip()
        # 前の残高が行に無いので増減は出せない。残高の記録としてだけ使う
        return {**base, "kind": "set", "actor": m.group("actor").strip(),
                "target": target, "delta": None,
                "balances": {target: balance} if balance is not None else {}}

    m = _RE_RESET.match(body)
    if m:
        balance = _amount(m.group("amount"))
        target = m.group("target").strip()
        return {**base, "kind": "reset", "actor": m.group("actor").strip(),
                "target": target, "delta": None,
                "balances": {target: balance} if balance is not None else {}}

    return None


# ------------------------------------------------------------
#  ログの追い読み
# ------------------------------------------------------------

def _log_path(cfg, server: str):
    return cfg.volume(server) / OPERATIONS_LOG_REL


def _read_tail(path, offset: int, max_bytes: int,
               inode: int | None = None) -> tuple[list[str], int, bool, int]:
    """offset から末尾までを読む。(行, 新しい offset, 巻き戻したか, inode) を返す。

    ローテーションでファイルが縮んだり作り直されたら offset を 0 に戻す。
    縮まずに作り直された場合を取りこぼさないよう inode も見る。
    1 回で読む量には上限を置き、超える分は捨てて末尾に飛ぶ
    （追いつけない量が溜まったときに監視ごと固まらせないため）。
    """
    try:
        stat = path.stat()
    except OSError as exc:
        log.warning("operations.log を stat できませんでした (%s): %s", path, exc)
        return [], offset, False, inode or 0
    size = stat.st_size
    current_inode = int(stat.st_ino)

    rewound = False
    if offset > size or (inode is not None and inode and inode != current_inode):
        # ローテーションか切り詰め。先頭から読み直す
        offset = 0
        rewound = True
    if size - offset > max_bytes:
        log.warning("operations.log の未読が %d バイトあるので末尾 %d バイトだけ見ます",
                    size - offset, max_bytes)
        offset = size - max_bytes

    if offset >= size:
        return [], size, rewound, current_inode

    try:
        with path.open("rb") as fp:
            fp.seek(offset)
            chunk = fp.read(size - offset)
    except OSError as exc:
        log.warning("operations.log を読めませんでした (%s): %s", path, exc)
        return [], offset, rewound, current_inode

    # 書き込み途中の最終行は次回に回す
    cut = chunk.rfind(b"\n")
    if cut < 0:
        return [], offset, rewound, current_inode
    consumed = cut + 1
    text = chunk[:consumed].decode("utf-8", "replace")
    return text.splitlines(), offset + consumed, rewound, current_inode


# ------------------------------------------------------------
#  R4: 所持金の増え方
# ------------------------------------------------------------

def rule_money_velocity(cfg) -> list[Alert]:
    """3 台の operations.log を前回の続きから読み、増加が速すぎる人を拾う。

    読取位置は state（economy.json）に持つ。毎回先頭から読み直さない。
    初回はベースラインを作るだけでアラートを出さない。
    """
    state = db.load_state(STATE_NAME, cfg)
    files = state.get("files")
    if not isinstance(files, dict):
        files = {}

    max_bytes = int(cfg.threshold("r4.max_bytes", DEFAULT_R4_MAX_BYTES))
    evidence_lines = int(cfg.threshold("r4.evidence_lines", DEFAULT_R4_EVIDENCE_LINES))

    # プレイヤーごとの集計。サーバーをまたぐと同じ取引が複数のログに出る
    # ことがあるので、raw 行の重複は落としてから足す
    per_player: dict[str, dict] = {}
    first_run_servers: list[str] = []
    seen_raw: set[str] = set()

    for server in sorted(cfg.servers):
        path = _log_path(cfg, server)
        entry = files.get(server) or {}
        try:
            offset = int(entry.get("offset") or 0)
        except (TypeError, ValueError):
            offset = 0
        try:
            inode = int(entry.get("inode") or 0)
        except (TypeError, ValueError):
            inode = 0

        if "offset" not in entry:
            # 初回。今の末尾を覚えるだけで中身は見ない。
            # ★ stat に失敗したときは記録を残さない。offset 0 で覚えてしまうと
            #   次回にファイル全体を読んでアラートが噴き出す
            try:
                stat = path.stat()
            except OSError as exc:
                log.warning("operations.log が見つかりません (%s): %s", path, exc)
                continue
            files[server] = {"offset": stat.st_size, "inode": int(stat.st_ino)}
            first_run_servers.append(server)
            continue

        lines, new_offset, rewound, new_inode = _read_tail(path, offset, max_bytes, inode)
        files[server] = {"offset": new_offset, "inode": new_inode}
        if rewound:
            log.info("%s の operations.log が巻き戻ったので先頭から読み直しました", server)

        for line in lines:
            event = parse_line(line)
            if event is None:
                continue
            if event["currency"] not in WATCHED_CURRENCIES:
                continue
            if event["raw"] in seen_raw:
                continue
            seen_raw.add(event["raw"])

            delta = event.get("delta")
            if delta is None or delta <= 0:
                continue
            name = event["target"]
            slot = per_player.setdefault(name, {
                "gained": 0.0, "events": 0, "servers": set(),
                "first_ts": None, "last_ts": None, "lines": [],
                "last_balance": None,
            })
            slot["gained"] += float(delta)
            slot["events"] += 1
            slot["servers"].add(server)
            ts = event.get("ts")
            if ts is not None:
                slot["first_ts"] = ts if slot["first_ts"] is None else min(slot["first_ts"], ts)
                slot["last_ts"] = ts if slot["last_ts"] is None else max(slot["last_ts"], ts)
            balance = (event.get("balances") or {}).get(name)
            if balance is not None:
                slot["last_balance"] = balance
            if len(slot["lines"]) < evidence_lines:
                slot["lines"].append(event["raw"])

    state["files"] = files
    state["last_run"] = int(time.time())
    db.save_state(STATE_NAME, state, cfg)

    if first_run_servers:
        log.info("R4: %s は初回実行なのでベースラインだけ作りました",
                 ", ".join(first_run_servers))
    if not per_player:
        return []

    limit = float(cfg.threshold("r4.gain_per_min", DEFAULT_R4_GAIN_PER_MIN))
    min_gain = float(cfg.threshold("r4.min_gain", DEFAULT_R4_MIN_GAIN))
    min_span = float(cfg.threshold("r4.min_span_sec", DEFAULT_R4_MIN_SPAN_SEC))
    factor = float(cfg.threshold("r4.alert_factor", DEFAULT_R4_ALERT_FACTOR))

    flagged = {
        name: slot for name, slot in per_player.items()
        if slot["gained"] >= min_gain
        and slot["gained"] / (max(_span(slot, min_span), 1.0) / 60.0) >= limit
    }
    if not flagged:
        return []

    uuids = _lookup_uuids(cfg, sorted(flagged))

    alerts: list[Alert] = []
    for name in sorted(flagged):
        slot = flagged[name]
        span = max(_span(slot, min_span), 1.0)
        rate = slot["gained"] / (span / 60.0)
        servers = sorted(slot["servers"])
        alerts.append(Alert(
            rule="r4_money_velocity",
            severity=3 if rate >= limit * factor else 2,
            player_uuid=uuids.get(name.lower(), ""),
            player_name=name,
            server=servers[0] if len(servers) == 1 else None,
            item_class="money",
            delta=slot["gained"],
            window_sec=int(span),
            summary=(
                f"{name} の所持金が {int(span)} 秒で {slot['gained']:,.0f} 増えました"
                f"（{rate:,.0f}/分 > 閾値 {limit:,.0f}/分 / {slot['events']} 件"
                f" / {'+'.join(servers)}）"
            ),
            evidence={
                "gained": slot["gained"],
                "events": slot["events"],
                "span_sec": int(span),
                "rate_per_min": rate,
                "threshold_per_min": limit,
                "servers": servers,
                "last_balance": slot["last_balance"],
                # ★ 判定に使った生の行をそのまま入れる（あとから人間が追えるように）
                "lines": slot["lines"],
            },
        ))
    return alerts


def _span(slot: dict, min_span: float) -> float:
    """そのプレイヤーの取引が広がっていた秒数。下限を置いて瞬間風速を丸める"""
    first, last = slot.get("first_ts"), slot.get("last_ts")
    if first is None or last is None:
        return min_span
    return max(float(last) - float(first), min_span)


def _lookup_uuids(cfg, names: list[str]) -> dict[str, str]:
    """名前から UUID を引く。operations.log には UUID が入っていないため。

    co_user は prefix ごとに別表なので 3 つ舐める。引けなければ空文字。
    """
    if not names:
        return {}
    from . import coreprotect

    joined = ",".join(db.quote(n) for n in names)
    parts = [
        f"SELECT user, uuid FROM {prefix}user WHERE user IN ({joined}) AND uuid IS NOT NULL"
        for _server, prefix in coreprotect.prefixes(cfg)
    ]
    if not parts:
        return {}
    try:
        rows = db.query(" UNION ALL ".join(parts), cfg)
    except db.DBError as exc:
        log.warning("UUID の解決に失敗しました: %s", exc)
        return {}

    out: dict[str, str] = {}
    for row in rows:
        if len(row) < 2 or not row[0] or not row[1]:
            continue
        out.setdefault(str(row[0]).lower(), str(row[1]))
    return out


# ------------------------------------------------------------
#  R5: マネーサプライの定点観測
# ------------------------------------------------------------

def record_money_supply(cfg) -> None:
    """通貨の総量まわりを dupewatch_metrics に記録する。アラートは出さない。

    残高テーブルが読めないので、operations.log の "New balance:" を
    プレイヤーごとに最後まで舐めて「最後に観測された残高」を集める。
    3 台ぶんを混ぜ、同じ人は一番新しい行の値を採る。

    ★ R4 とは読取位置を共有しない（R4 の追い読みを壊さないため、毎回
      先頭から独立に読む）。ファイルは合計でも数 MB なので実害はない。
    """
    if cfg.dry_run:
        log.info("[dry-run] マネーサプライの記録を飛ばしました")
        return

    max_bytes = int(cfg.threshold("r5.max_bytes", DEFAULT_R5_MAX_BYTES))
    recent_sec = float(cfg.threshold("r5.recent_sec", DEFAULT_R5_RECENT_SEC))

    balances: dict[str, tuple[float, float]] = {}   # 名前 -> (ログ内時刻, 残高)
    latest_ts: float | None = None
    events: list[tuple[float, str, float]] = []     # (ログ内時刻, kind, 額)
    seen_raw: set[str] = set()

    for server in sorted(cfg.servers):
        path = _log_path(cfg, server)
        lines, _offset, _rewound, _inode = _read_tail(path, 0, max_bytes)
        for line in lines:
            event = parse_line(line)
            if event is None or event["currency"] not in WATCHED_CURRENCIES:
                continue
            if event["raw"] in seen_raw:
                continue
            seen_raw.add(event["raw"])

            ts = event.get("ts")
            if ts is not None and (latest_ts is None or ts > latest_ts):
                latest_ts = ts
            for name, value in (event.get("balances") or {}).items():
                if value is None:
                    continue
                key = ts if ts is not None else 0.0
                known = balances.get(name)
                if known is None or key >= known[0]:
                    balances[name] = (key, float(value))
            delta = event.get("delta")
            if ts is not None and delta is not None:
                events.append((ts, event["kind"], float(delta)))

    if not balances:
        log.info("R5: operations.log から残高を 1 件も読めませんでした")
        return

    values = sorted(v for _ts, v in balances.values())
    total = sum(values)
    count = len(values)
    median = values[count // 2] if count % 2 else (values[count // 2 - 1] + values[count // 2]) / 2.0
    top = values[-1] if values else 0.0

    metrics = {
        "money_supply_total": total,
        "money_holders": float(count),
        "money_mean": total / count if count else 0.0,
        "money_median": median,
        "money_max": top,
        "money_top1_share": (top / total) if total > 0 else 0.0,
    }

    # 直近 24 時間の発行・回収。壁時計ではなくログ内の最新時刻を基準にするので
    # ホスト(UTC)とコンテナ(JST)のずれの影響を受けない
    if latest_ts is not None:
        floor = latest_ts - recent_sec
        created = sum(a for ts, kind, a in events if ts >= floor and kind == "gave")
        destroyed = sum(-a for ts, kind, a in events if ts >= floor and kind == "took")
        transferred = sum(a for ts, kind, a in events if ts >= floor and kind == "paid")
        metrics["money_created_recent"] = created
        metrics["money_destroyed_recent"] = destroyed
        metrics["money_net_recent"] = created - destroyed
        metrics["money_transferred_recent"] = transferred

    _write_metrics(metrics, cfg)
    log.info("R5: マネーサプライを記録しました（%d 人 / 総額 %.0f）", count, total)


def _write_metrics(metrics: dict[str, float], cfg) -> None:
    """dupewatch_metrics へ 1 回の INSERT でまとめて入れる。

    主キーが (taken_at, metric) なので、同じ秒に 2 回走っても衝突しないよう
    ON DUPLICATE KEY UPDATE で上書きする。
    """
    rows = ",".join(
        f"(NOW(), {db.quote(name[:48])}, {float(value)!r})"
        for name, value in sorted(metrics.items())
    )
    if not rows:
        return
    db.execute(
        "INSERT INTO dupewatch_metrics (taken_at, metric, value) VALUES "
        f"{rows} ON DUPLICATE KEY UPDATE value = VALUES(value)",
        cfg, cfg.alert_db,
    )
