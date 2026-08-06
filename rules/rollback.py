# ============================================================
#  dupewatch - R6 インベントリの巻き戻り検知
#
#  dupewatch-agent（Java 側）が join / quit / transfer の瞬間に撮った
#  dupewatch_snapshot を読み、「入室したときの持ち物が、退出したときの
#  持ち物ではなく、それより古い持ち物に戻っている」人を拾う。
#
#  なぜこれで複製が捕まるか（2026-08-05 に実際に起きた事例）:
#    MySqlPlayerBridge の同期にサーバーを跨ぐロックが無く、退出保存が
#    ロックを取らない。転送先の読み込みが転送元の書き込みを追い越すと
#    持ち物だけが古い状態に戻る。使ったはずのアイテムが手元に復活するので、
#    残高だけが増える（95,320 円 → 27,740,528 円。25 回中 9 回成立）。
#
#  判定（DESIGN.md の契約。ここからずらさないこと）:
#    cause=join / join_late の行について
#      直前の quit / transfer と inv・ender の両方が一致    -> 正常。何も出さない
#      不一致 かつ それより古い同一プレイヤーの行と両方一致  -> 巻き戻り確定。severity 3
#      不一致 かつ 過去のどれとも一致しない                  -> 何も出さない（正常な変化）
#      slots_used が 0 同士の一致                           -> 判定から外す
#      after_ms が下限（既定 3000ms）未満                    -> 判定から外す
#      直前行が無い                                         -> 「判断不能」として記録する
#
#  ★ 一致には ender_hash も要る（2026-08-06）。エージェント側の Verdict が
#    inv と ender の両方一致を要求するので、ここで inv だけを見ていると
#    同じ入室について 2 つの結論が出る。どちらかの hash が NULL のときは
#    「一致」にしない（null == null を一致にすると中身を見ずに結論が出る）。
#  ★ mc_version が違う行どうしは比較しない（判断不能に倒す）。
#    ハッシュの材料が DataVersion 依存なので、MC を更新すると過去の全ハッシュが
#    比較不能になる。ここで判断不能に倒さないと「不一致だが過去のどれとも
#    一致しない = 正常な変化」に落ちて、更新後は静かに何も検知しなくなる。
#
#  ★ 巻き戻りを確定したら dupewatch_flag に source='r6' で行を書く。
#    エージェントは source='agent' の行だけを自動解除する契約なので、
#    R6 が書いた行は /dupewatch clear <player> <理由> でしか外れない。
#    逆に、エージェントが立てた行を R6 が確定できなかったときも自動解除はしない
#    （下の _dispute_alert のコメント）。
#
#  ★ evidence 列（MEDIUMBLOB）は絶対に SELECT しない。
#    lib/db.py は docker exec 越しの `mysql -B` なので、バイナリを通すと
#    タブ・改行・NUL のエスケープで内容が壊れる。ここでは LENGTH(evidence) で
#    「証拠が残っているか」だけを見る。中身が要るときは Java 側の
#      /dupewatch dump <id>
#    で取り出すこと。同じ注意はアラートの本文にも入れてある。
#  ★ inv_hash は BINARY(16) なので、必ず HEX(inv_hash) で読む。
#  ★ 初回実行は判定しない。現在位置（最大 id）を保存して終わる。
#    エージェントを入れた直後は「直前行が無い」人だらけになるため。
# ============================================================

from __future__ import annotations

import json
import logging
import re

from lib import db
from lib.notify import Alert

log = logging.getLogger("dupewatch.rollback")

STATE_NAME = "rollback"

# 巻き戻りが確定したもの。severity は最高（3）
RULE_ID = "r6_inventory_rollback"
# 直前行が無くて判定できなかったもの。severity 1（記録だけ）。
# ★ 確定分とルール ID を分けてある。notify のクールダウンは
#   (プレイヤー, ルール) 単位で畳むので、同じ ID にすると先に出た
#   「判断不能(INFO)」が後から出る「巻き戻り確定(ALERT)」を飲み込んでしまう
RULE_ID_UNKNOWN = "r6_rollback_unknown"
# エージェントが立てたフラグを R6 が裏付けられなかったもの。severity 2。
# ★ 自動解除はしない（後述）。人に判断を回すための通知
RULE_ID_DISPUTE = "r6_agent_flag_unconfirmed"

# 判定対象の cause と、比較の基準になる cause
JOIN_CAUSES = ("join", "join_late")
DEPARTURE_CAUSES = ("quit", "transfer")

# 制限フラグの表。エージェントと共有する（schema.sql 参照）
FLAG_TABLE = "dupewatch_flag"
# source 列の語彙。ここを変えると Java 側の Store.FlagRow と食い違う
FLAG_SOURCE_R6 = "r6"
FLAG_SOURCE_AGENT = "agent"

# 列の長さ。はみ出したまま INSERT すると strict mode で落ちる
FLAG_LIMITS = {"reason": 255, "flagged_server": 16}

# ------------------------------------------------------------
#  既定の閾値（config.env の THRESHOLD_R6_* で上書きできる）
# ------------------------------------------------------------
# 入室から撮影までの遅延がこれ未満の行は判定しない。
# MySqlPlayerBridge の復元が終わる前に撮った可能性があり、
# 「まだ入っていないだけ」を巻き戻りと読み違えるため。
# 早すぎた join は、同じ入室の join_late のほうで判定される
DEFAULT_MIN_AFTER_MS = 3000.0

# 1 人あたり何行さかのぼって「過去の持ち物」を探すか。
# 時間ではなく行数で切る。時間で切ると、久しぶりに来た人の直前行が窓の外に
# 落ちて「判断不能」が量産されるため（索引 (player_uuid, ts_ms) が効くので
# 何日前の行でもコストは変わらない）
DEFAULT_HISTORY_ROWS = 40.0

# 1 回の実行で判定する join 行の上限。詰まったときに監視ごと固まらせない
DEFAULT_MAX_ROWS = 500.0

# 増えたクラスを summary に何件まで並べるか。
# dupewatch_alert.summary は VARCHAR(255) で notify 側が黙って切り詰めるので、
# 1 行に詰め込みすぎない（全件は evidence の gained に入っている）
GAINED_LIMIT = 4

# 証拠 blob の取り出し方。アラート本文にもそのまま出す
DUMP_HINT = "/dupewatch dump"
# フラグの解除の仕方。理由が必須なので、案内にも <理由> まで書く
CLEAR_HINT = "/dupewatch clear <player> <理由>"

# snapshot.summary をアラートの evidence に載せるときの長さ。
# evidence 全体は notify 側で切り詰められるので、1 行あたりで詰め込みすぎない
SUMMARY_BRIEF_CHARS = 160

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?"
                      r"[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}$")

# スナップショットの表から読む列。★ evidence は LENGTH() でしか触らない。
# 並び順を変えたら _row() の添字も一緒に直すこと
_SNAPSHOT_COLUMNS = (
    "id, ts_ms, server, player_uuid, player_name, LOWER(cause), to_server, after_ms, "
    "mc_version, HEX(inv_hash), HEX(ender_hash), HEX(prev_inv_hash), slots_used, "
    "classes, summary, LENGTH(evidence)"
)
_SNAPSHOT_COLUMN_COUNT = 16


# ------------------------------------------------------------
#  行の読み取り
# ------------------------------------------------------------

def _int(value, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _classes(raw) -> dict[str, float]:
    """classes 列（JSON）を {クラス: 数量} にする。読めなければ空"""
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        log.debug("classes を JSON として読めませんでした")
        return {}
    if not isinstance(data, dict):
        return {}
    out: dict[str, float] = {}
    for key, value in data.items():
        try:
            out[str(key)] = float(value)
        except (TypeError, ValueError):
            continue
    return out


def _row(raw: list) -> dict | None:
    """SELECT の 1 行を辞書にする。列が足りない行は捨てる"""
    if len(raw) < _SNAPSHOT_COLUMN_COUNT:
        log.warning("スナップショットの行を解釈できませんでした（列数 %d）", len(raw))
        return None
    return {
        "id": _int(raw[0]),
        "ts_ms": _int(raw[1]),
        "server": raw[2] or "",
        "uuid": (raw[3] or "").strip(),
        # 撮った側が残した名前。NULL のときだけ CoreProtect から引き直す
        "player_name": (raw[4] or "").strip() or None,
        "cause": (raw[5] or "").strip().lower(),
        "to_server": raw[6],
        "after_ms": _int(raw[7]),
        "mc_version": (raw[8] or "").strip() or None,
        # HEX() は大文字で返る。念のため揃えておく
        "inv_hash": (raw[9] or "").strip().upper() or None,
        "ender_hash": (raw[10] or "").strip().upper() or None,
        "prev_inv_hash": (raw[11] or "").strip().upper() or None,
        "slots_used": _int(raw[12]),
        "classes": _classes(raw[13]),
        "summary": (raw[14] or "").strip() or None,
        # ★ 中身ではなくバイト数。0 / None なら証拠が残っていない
        "evidence_bytes": _int(raw[15]),
    }


def _same_content(a: dict, b: dict) -> bool:
    """2 つの行が「同じ持ち物」か。inv と ender の両方が一致したときだけ True。

    ★ どちらかの hash が NULL なら一致にしない。null == null を一致にすると、
      中身を 1 バイトも見ずに結論が出てしまう（エージェント側の Verdict にも
      同じ注意が書いてある）。
    """
    for key in ("inv_hash", "ender_hash"):
        left = a.get(key)
        right = b.get(key)
        if not left or not right or left != right:
            return False
    return True


def _comparable(a: dict, b: dict) -> bool:
    """mc_version が同じ（または片方が未記録）か。

    ハッシュの材料である serializeAsBytes() の出力は DataVersion 依存なので、
    版をまたぐ行どうしのハッシュ比較には意味が無い。両方に記録があって
    食い違うときだけ「比較できない」とする（片方が未記録のときは、
    エージェントを入れ替えた直後に判断不能が噴き出さないよう従来どおり比べる）。
    """
    left = a.get("mc_version")
    right = b.get("mc_version")
    if not left or not right:
        return True
    return left == right


def _order(row: dict) -> tuple[int, int]:
    """時系列の並び。同じミリ秒に複数行あるので id を second key にする"""
    return (row["ts_ms"], row["id"])


# ------------------------------------------------------------
#  問い合わせ
# ------------------------------------------------------------

def _max_id(cfg) -> int | None:
    """スナップショット表の現在位置。表がまだ無ければ None"""
    try:
        rows = db.query("SELECT MAX(id) FROM dupewatch_snapshot", cfg, cfg.alert_db)
    except db.DBError as exc:
        # エージェントが未導入 / schema.sql が未適用のときはここに来る。
        # 監視全体は止めない
        log.info("dupewatch_snapshot を読めません（エージェント未導入か schema 未適用）: %s", exc)
        return None
    if not rows or not rows[0] or rows[0][0] is None:
        return 0
    return _int(rows[0][0])


def _candidates(cfg, last_id: int, limit: int) -> list[dict]:
    """前回の続きから join / join_late の行を取る。

    cause には索引が無いので、主キーの範囲（id > last_id）で先に絞る。
    """
    causes = ",".join(db.quote(c) for c in JOIN_CAUSES)
    sql = (
        f"SELECT {_SNAPSHOT_COLUMNS} FROM dupewatch_snapshot"
        f" WHERE id > {int(last_id)} AND LOWER(cause) IN ({causes})"
        f" ORDER BY id LIMIT {int(limit)}"
    )
    out: list[dict] = []
    for raw in db.query(sql, cfg, cfg.alert_db):
        row = _row(raw)
        if row is not None:
            out.append(row)
    return out


def _history(cfg, uuid: str, before_ts_ms: int, rows: int) -> list[dict]:
    """そのプレイヤーの、指定時刻以前のスナップショットを新しい順に取る。

    索引 (player_uuid, ts_ms) に乗せるため uuid と ts_ms だけで絞る。
    戻り値は古い順に並べ替えてから返す。
    """
    sql = (
        f"SELECT {_SNAPSHOT_COLUMNS} FROM dupewatch_snapshot"
        f" WHERE player_uuid = {db.quote(uuid)} AND ts_ms <= {int(before_ts_ms)}"
        f" ORDER BY ts_ms DESC, id DESC LIMIT {int(rows)}"
    )
    try:
        raw_rows = db.query(sql, cfg, cfg.alert_db)
    except db.DBError as exc:
        log.warning("スナップショットの履歴を読めませんでした: %s", exc)
        return []
    out = [r for r in (_row(raw) for raw in raw_rows) if r is not None]
    out.sort(key=_order)
    return out


# ------------------------------------------------------------
#  名前の解決
# ------------------------------------------------------------

def _uuid_variants(uuid: str) -> list[str]:
    """co_user.uuid はハイフンつき小文字（実測）。どちらの形でも引けるようにする"""
    s = (uuid or "").strip()
    if not _UUID_RE.match(s):
        return []
    plain = s.replace("-", "").lower()
    dashed = f"{plain[0:8]}-{plain[8:12]}-{plain[12:16]}-{plain[16:20]}-{plain[20:32]}"
    return sorted({dashed, plain, s, s.lower()})


def _plain(uuid: str) -> str:
    return (uuid or "").replace("-", "").strip().lower()


def _load_names(uuids: set[str], cfg) -> dict[str, str]:
    """co_user から名前を引く。キーはハイフン無し小文字の UUID。

    ★ これはフォールバック。dupewatch_snapshot.player_name に名前が入っている
      ので、そちらが NULL だった UUID にだけ使う。CoreProtect の table-prefix は
      サーバーごとに違ううえ、その台に来たことがない人は co_user に居ないので、
      名前の正はスナップショット側に置く。
    引けなくても検知は続ける（表示が UUID になるだけ）。
    """
    names: dict[str, str] = {}
    variants: list[str] = []
    for uuid in uuids:
        variants.extend(_uuid_variants(uuid))
    if not variants:
        return names

    try:
        from . import coreprotect
    except ImportError as exc:
        log.info("名前を引けません（rules.coreprotect が未提供）: %s", exc)
        return names

    joined = ",".join(db.quote(v) for v in sorted(set(variants)))
    parts = [
        f"SELECT uuid, user FROM {prefix}user"
        f" WHERE uuid IN ({joined}) AND user IS NOT NULL"
        for _server, prefix in coreprotect.prefixes(cfg)
    ]
    if not parts:
        return names
    try:
        rows = db.query(" UNION ALL ".join(parts), cfg)
    except db.DBError as exc:
        log.debug("名前の解決に失敗しました: %s", exc)
        return names
    for row in rows:
        if len(row) < 2 or not row[0] or not row[1]:
            continue
        names.setdefault(_plain(row[0]), str(row[1]).strip())
    return names


# ------------------------------------------------------------
#  判定
# ------------------------------------------------------------

def _previous_departure(history: list[dict], join: dict) -> dict | None:
    """join の直前にある quit / transfer の行。無ければ None"""
    key = _order(join)
    found = None
    for row in history:
        if _order(row) >= key:
            continue
        if row["cause"] in DEPARTURE_CAUSES:
            found = row          # 古い順なので、最後に残るのが「直前」
    return found


def _older_match(history: list[dict], previous: dict, join: dict) -> dict | None:
    """previous より古い行の中から、join と持ち物が同じものを探す。

    複数見つかったら一番新しいものを返す（= どの時点まで戻ったか）。
    ★ 一致は inv と ender の両方（_same_content）。エージェント側の Verdict と
      同じ条件にしないと、同じ入室について 2 つの結論が出る。
    ★ 空インベントリ同士（slots_used が 0 同士）の一致は偶然なので除外する。
    ★ mc_version が違う行は比較しない（ハッシュの材料が版依存）。
    ★ previous より古い行に限るのは、同じ入室の join と join_late が
      互いに一致してしまうのを避けるため。
    """
    limit = _order(previous)
    found = None
    for row in history:
        if _order(row) >= limit:
            continue
        if not _comparable(row, join):
            continue
        if not _same_content(row, join):
            continue
        if row["slots_used"] == 0 and join["slots_used"] == 0:
            continue
        found = row
    return found


def _gained(previous: dict, join: dict) -> dict[str, float]:
    """退出時に持っていたはずの量と、入室時の量の差。増えた分だけを返す"""
    before = previous["classes"]
    after = join["classes"]
    out: dict[str, float] = {}
    for key in set(before) | set(after):
        delta = after.get(key, 0.0) - before.get(key, 0.0)
        if delta > 0:
            out[key] = delta
    return out


def _fmt(value: float) -> str:
    """人が読む数値。物理通貨は 7 桁を超えるので指数表記にしない"""
    if value == int(value):
        return f"{int(value):,}"
    return f"{value:,.2f}"


def _brief(row: dict) -> dict:
    """evidence に載せる 1 行ぶんの要約。★ evidence 列の中身は入れない"""
    summary = row.get("summary")
    return {
        "id": row["id"],
        "ts_ms": row["ts_ms"],
        "cause": row["cause"],
        "server": row["server"],
        "to_server": row["to_server"],
        "after_ms": row["after_ms"],
        "mc_version": row["mc_version"],
        "inv_hash": row["inv_hash"],
        "ender_hash": row["ender_hash"],
        "slots_used": row["slots_used"],
        "classes": row["classes"],
        # エージェントが書いた人が読める要約。evidence 列（BLOB）は Python から
        # 読めないので、人がアラートだけで中身の見当をつけられる唯一の材料
        "summary": summary[:SUMMARY_BRIEF_CHARS] if summary else None,
        # 証拠 blob は「何バイト残っているか」だけ。中身は /dupewatch dump で取る
        "evidence_bytes": row["evidence_bytes"],
    }


def _unknown_alert(join: dict, name: str, reason: str) -> Alert:
    """判断不能。潔白扱いにしないため、記録だけは必ず残す（severity 1）"""
    return Alert(
        rule=RULE_ID_UNKNOWN,
        severity=1,
        player_uuid=join["uuid"],
        player_name=name,
        server=join["server"],
        item_class="unknown",
        delta=0.0,
        window_sec=0,
        summary=(
            f"{name} の入室時の持ち物を照合できませんでした（{reason}）。"
            f"潔白ではなく判断不能です。証拠は {DUMP_HINT} {join['id']}"
        ),
        evidence={
            "verdict": "unknown",
            "reason": reason,
            "join": _brief(join),
            "note": (
                "直前の quit / transfer が無いので比較できない。"
                "queue から main への転送は XServer を通らない（queuegate の "
                "ProxyBridge.connect() が直接 Connect を送る）ため、"
                "この経路にはマニフェストが残らない。"
                f"持ち物の中身は Python から読めない（evidence 列は BLOB で "
                f"docker exec 越しの mysql では壊れる）。{DUMP_HINT} <id> で取ること"
            ),
        },
    )


def _dispute_alert(join: dict, name: str, flag: dict, verdict: str) -> Alert:
    """エージェントが立てたフラグを R6 が裏付けられなかったときの通知（severity 2）。

    ★ ここで自動解除しないのは、解除が事故になりうるから。
      R6 が「巻き戻りを確定できない」と言えるのは、
        ・本当に誤検知だった
        ・比較に使う行が届いていない / 版が変わって比較できない
        ・複製したあと持ち物を動かしてハッシュが変わった
      のどれでもありうる。区別できないものを機械が解除すると、
      複製の被疑者の制限が黙って外れる。人に判断を回して
      /dupewatch clear <player> <理由> で理由付きで解除させる。
    """
    flagged_ago = max(join["ts_ms"] - flag["flagged_at_ms"], 0) // 1000
    return Alert(
        rule=RULE_ID_DISPUTE,
        severity=2,
        player_uuid=join["uuid"],
        player_name=name,
        server=join["server"],
        item_class="flag",
        delta=0.0,
        window_sec=int(flagged_ago),
        summary=(
            f"{name} はエージェントが制限していますが、R6 では巻き戻りを確定できません"
            f"（今回の判定: {verdict}）。自動解除はしていません。"
            f"確認して解除するなら {CLEAR_HINT}"
        ),
        evidence={
            "verdict": "disputed",
            "r6_verdict": verdict,
            "flag": {
                "source": flag["source"],
                "reason": flag["reason"],
                "shadow": flag["shadow"],
                "matched_snapshot_id": flag["matched_snapshot_id"],
                "latest_snapshot_id": flag["latest_snapshot_id"],
                "flagged_server": flag["flagged_server"],
                "flagged_at_ms": flag["flagged_at_ms"],
            },
            "join": _brief(join),
            "clear_command": CLEAR_HINT,
            "note": (
                "エージェントの判定は「5 分待てない場合の速い経路」であって "
                "第二の意見ではない。ただし R6 が確定できないことは潔白の証明にも "
                "ならないので、フラグは自動では外さない。人が中身を "
                f"{DUMP_HINT} <id> で見てから判断すること"
            ),
        },
    )


# ------------------------------------------------------------
#  制限フラグ（dupewatch_flag）
#
#  エージェントと共有する表。書く側が 2 つあり、source 列でどちらが立てたかを
#  区別する。エージェントは自分が立てた分（source='agent'）だけを自動解除する
#  契約なので、R6 が書いた行は人が理由を付けないと外れない。
# ------------------------------------------------------------

_FLAG_COLUMNS = (
    "player_uuid, active, shadow, reason, matched_snapshot_id, latest_snapshot_id, "
    "flagged_server, flagged_at_ms, source, released_by, released_at_ms, release_reason"
)


def _clip(value, column: str) -> str:
    """列の長さに合わせて詰める。はみ出したまま INSERT すると strict mode で落ちる"""
    limit = FLAG_LIMITS.get(column)
    s = "" if value is None else str(value)
    return s if limit is None or len(s) <= limit else s[:limit]


def _flag_row(raw: list) -> dict | None:
    if len(raw) < 12:
        log.warning("フラグの行を解釈できませんでした（列数 %d）", len(raw))
        return None
    return {
        "uuid": (raw[0] or "").strip(),
        "active": _int(raw[1]) == 1,
        "shadow": _int(raw[2]) == 1,
        "reason": raw[3] or "",
        "matched_snapshot_id": None if raw[4] is None else _int(raw[4]),
        "latest_snapshot_id": None if raw[5] is None else _int(raw[5]),
        "flagged_server": raw[6] or "",
        "flagged_at_ms": _int(raw[7]),
        # 語彙は 'agent' / 'r6'。想定外の値は「知らない誰かが立てた」として扱う
        "source": (raw[8] or "").strip().lower(),
        "released_by": raw[9],
        "released_at_ms": None if raw[10] is None else _int(raw[10]),
        "release_reason": raw[11],
    }


def _load_flags(cfg, uuids: set[str]) -> dict[str, dict]:
    """対象プレイヤーの現在のフラグを 1 回の SELECT で読む。

    表がまだ無い（schema 未適用 / エージェント未導入）ときは空を返して
    巻き戻りの検知だけ続ける。フラグが読めないことで通知が止まらないようにする。
    """
    targets = sorted({u for u in uuids if u})
    if not targets:
        return {}
    joined = ",".join(db.quote(u) for u in targets)
    sql = f"SELECT {_FLAG_COLUMNS} FROM {FLAG_TABLE} WHERE player_uuid IN ({joined})"
    try:
        raw_rows = db.query(sql, cfg, cfg.alert_db)
    except db.DBError as exc:
        log.info("%s を読めません（schema 未適用の可能性）: %s", FLAG_TABLE, exc)
        return {}
    out: dict[str, dict] = {}
    for raw in raw_rows:
        row = _flag_row(raw)
        if row and row["uuid"]:
            out[row["uuid"]] = row
    return out


def _raise_flag(cfg, join: dict, previous: dict, matched: dict, reason: str) -> bool:
    """巻き戻りを確定した人に source='r6' でフラグを立てる。書けたら True。

    既に行があるときの扱い（ここが agent との競合の決め方）:
      source='agent' で active … active を維持したまま source を 'r6' に格上げし、
          reason を R6 の判定で置き換える。記録の正は R6 で、エージェントの判定は
          「5 分待てない場合の速い経路」なので、確定版が出たらそちらに寄せる。
          格上げするとエージェントの自動解除（自分が立てた分だけ）の対象から
          外れる。これが狙いで、確定した制限が WATCH 相で黙って外れなくなる。
      source='r6' で active … 同じ扱い。今回の id と理由に更新する。
      解除済み（active=0） … active=1 に戻し、released_* を NULL に戻す。
          「解除済みなのに制限中」という読めない状態を残さないため。
          前の解除の記録はアラートの evidence.flag_before に写してある。

    ★ shadow はこちらの慣らし運転の設定をそのまま渡す。shadow=1 の行を
      エージェントは記録だけに使い、実際の制限には使わない契約。
    """
    values = (
        f"{db.quote(join['uuid'])}, 1, {1 if cfg.shadow else 0}, "
        f"{db.quote(_clip(reason, 'reason'))}, "
        f"{int(matched['id'])}, {int(previous['id'])}, "
        f"{db.quote(_clip(join['server'], 'flagged_server'))}, {int(join['ts_ms'])}, "
        f"{db.quote(FLAG_SOURCE_R6)}, NULL, NULL, NULL"
    )
    sql = (
        f"INSERT INTO {FLAG_TABLE} ({_FLAG_COLUMNS}) VALUES ({values})"
        " ON DUPLICATE KEY UPDATE"
        " active = 1,"
        " shadow = VALUES(shadow),"
        " reason = VALUES(reason),"
        " matched_snapshot_id = VALUES(matched_snapshot_id),"
        " latest_snapshot_id = VALUES(latest_snapshot_id),"
        " flagged_server = VALUES(flagged_server),"
        " flagged_at_ms = VALUES(flagged_at_ms),"
        " source = VALUES(source),"
        " released_by = NULL, released_at_ms = NULL, release_reason = NULL"
    )
    try:
        db.execute(sql, cfg, cfg.alert_db)
    except db.DBError as exc:
        # 書けなくてもアラートは出す。「制限できなかった」ことを黙らせない
        log.error("R6: %s にフラグを書けませんでした（uuid=%s）: %s",
                  FLAG_TABLE, join["uuid"], exc)
        return False
    # --dry-run では db.execute が書き込みを飛ばすので、書けたことにしない
    return not cfg.dry_run


# ------------------------------------------------------------
#  本体
# ------------------------------------------------------------

def rule_inventory_rollback(cfg) -> list[Alert]:
    """R6。入室時の持ち物が過去の状態に巻き戻っていないかを見る。

    前回どこまで見たかは state（rollback.json）に id で持つ。
    初回は判定せず、現在位置だけを保存して終わる。
    """
    min_after_ms = int(cfg.threshold("r6.min_after_ms", DEFAULT_MIN_AFTER_MS))
    history_rows = max(int(cfg.threshold("r6.history_rows", DEFAULT_HISTORY_ROWS)), 2)
    max_rows = max(int(cfg.threshold("r6.max_rows", DEFAULT_MAX_ROWS)), 1)

    max_id = _max_id(cfg)
    if max_id is None:
        return []

    state = db.load_state(STATE_NAME, cfg)
    if "last_id" not in state:
        # 初回。ここで過去分をまとめて判定すると、エージェント導入前の
        # 記録が無い入室が全部「判断不能」になって噴き出す
        db.save_state(STATE_NAME, {"version": 1, "last_id": max_id}, cfg)
        log.info("R6: 初回実行なので現在位置（id=%d）だけ保存しました", max_id)
        return []

    last_id = _int(state.get("last_id"))

    try:
        candidates = _candidates(cfg, last_id, max_rows)
    except db.DBError as exc:
        # 読めなかったことを「巻き戻りが無かった」と取り違えないよう、
        # state は進めずに戻る（次回また同じ範囲を見る）
        log.warning("R6: 新しいスナップショットを読めませんでした: %s", exc)
        return []

    # 次回の開始位置。取り切れていれば表の現在位置まで進める
    # （join 以外の行を毎回読み飛ばさずに済む）
    if len(candidates) >= max_rows:
        next_id = max(row["id"] for row in candidates)
        log.info("R6: 上限 %d 件まで判定しました。残りは次回に回します", max_rows)
    else:
        next_id = max(max_id, last_id)
    db.save_state(STATE_NAME, {"version": 1, "last_id": next_id}, cfg)

    if not candidates:
        return []

    # プレイヤーごとに履歴を 1 回だけ引く（同じ入室の join と join_late で使い回す）。
    # 引く範囲は、その人の一番新しい候補の時刻まで
    latest: dict[str, int] = {}
    for row in candidates:
        if not row["uuid"]:
            continue
        latest[row["uuid"]] = max(latest.get(row["uuid"], 0), row["ts_ms"])
    histories = {uuid: _history(cfg, uuid, ts, history_rows)
                 for uuid, ts in latest.items()}

    # 名前は撮った側の player_name が正。NULL の分だけ CoreProtect から引き直す
    names: dict[str, str] = {}
    for row in candidates:
        if row["uuid"] and row["player_name"]:
            names.setdefault(_plain(row["uuid"]), row["player_name"])
    missing = {row["uuid"] for row in candidates
               if row["uuid"] and _plain(row["uuid"]) not in names}
    if missing:
        names.update(_load_names(missing, cfg))

    # 今立っているフラグ。巻き戻り確定時の上書きと、エージェントのフラグを
    # 裏付けられなかったときの通知に使う
    flags = _load_flags(cfg, {row["uuid"] for row in candidates})

    alerts: list[Alert] = []
    counters = {"normal": 0, "rollback": 0, "unknown": 0, "skipped": 0, "changed": 0,
                "flagged": 0, "disputed": 0}

    # 巻き戻りを確定した人と、それ以外の結論になった人（最後の 1 件だけ控える）。
    # エージェントのフラグをどう扱うかはループを回し切ってから決める
    rolled_back: set[str] = set()
    unresolved: dict[str, tuple[dict, str]] = {}

    for join in candidates:
        name = names.get(_plain(join["uuid"])) or join["uuid"]
        history = histories.get(join["uuid"]) or []

        if join["after_ms"] < min_after_ms:
            # 復元途中の可能性がある。同じ入室の join_late で判定する
            counters["skipped"] += 1
            log.debug("R6: id=%d は after_ms=%d(<%d) なので判定しません",
                      join["id"], join["after_ms"], min_after_ms)
            continue

        if not join["inv_hash"] or not join["ender_hash"]:
            # 片方でも欠けていると、エージェントと同じ条件（両方一致）で
            # 比べられない。潔白にも巻き戻りにもせず判断不能に倒す
            counters["unknown"] += 1
            unresolved[join["uuid"]] = (join, "判断不能")
            alerts.append(_unknown_alert(
                join, name, "入室時の inv_hash / ender_hash が記録されていない"))
            continue

        previous = _previous_departure(history, join)
        if previous is None:
            counters["unknown"] += 1
            unresolved[join["uuid"]] = (join, "判断不能")
            alerts.append(_unknown_alert(join, name, "直前の quit / transfer の記録が無い"))
            continue

        if not previous["inv_hash"] or not previous["ender_hash"]:
            counters["unknown"] += 1
            unresolved[join["uuid"]] = (join, "判断不能")
            alerts.append(_unknown_alert(
                join, name, "直前の quit / transfer に inv_hash / ender_hash が無い"))
            continue

        if not _comparable(previous, join):
            # MC の更新をまたいだ。ハッシュの材料が版依存なので比較に意味が無い。
            # ここを「不一致」に落とすと、更新後に静かに何も検知しなくなる
            counters["unknown"] += 1
            unresolved[join["uuid"]] = (join, "判断不能")
            alerts.append(_unknown_alert(
                join, name,
                f"mc_version が違う（入室 {join['mc_version']} / "
                f"直前 {previous['mc_version']}）ので比較できない"))
            continue

        if _same_content(previous, join):
            counters["normal"] += 1
            unresolved[join["uuid"]] = (join, "正常（直前の退出と一致）")
            continue

        matched = _older_match(history, previous, join)
        if matched is None:
            # 退出時と違うが、過去のどの状態とも一致しない。
            # 転送中に何かを消費した等の正常な変化なので何も言わない
            counters["changed"] += 1
            unresolved[join["uuid"]] = (join, "正常な変化（過去のどれとも一致しない）")
            continue

        counters["rollback"] += 1
        rolled_back.add(join["uuid"])

        gained = _gained(previous, join)
        top = max(gained.items(), key=lambda kv: kv[1]) if gained else None
        item_class = top[0] if top else "inventory"
        delta = top[1] if top else 0.0
        reverted_ms = join["ts_ms"] - matched["ts_ms"]
        previous_ago = (join["ts_ms"] - previous["ts_ms"]) // 1000
        matched_ago = reverted_ms // 1000

        gained_text = "、".join(
            f"{k} +{_fmt(v)}" for k, v in
            sorted(gained.items(), key=lambda kv: -kv[1])[:GAINED_LIMIT]
        ) or "クラスの増加なし"

        # 「いつの状態に戻ったか」が一目で分かる並びにする
        summary = (
            f"{name} の持ち物が入室時に巻き戻りました"
            f"（{join['cause']} #{join['id']}@{join['server']} が "
            f"{previous_ago} 秒前の {previous['cause']} #{previous['id']} と不一致で、"
            f"{matched_ago} 秒前の {matched['cause']} #{matched['id']} と一致）。"
            f"{gained_text}。中身は {DUMP_HINT} {join['id']}"
        )

        # ★ 確定したのでフラグを立てる（source='r6'）。エージェントは
        #   source='agent' の行しか自動解除しないので、この行は
        #   /dupewatch clear <player> <理由> でしか外れない。
        #   既に行があるときの扱いは _raise_flag のコメント参照
        flag_before = flags.get(join["uuid"])
        flag_reason = (
            f"R6: {join['cause']} #{join['id']} の持ち物が "
            f"#{matched['id']}（{matched_ago} 秒前）の状態に巻き戻っています"
        )
        flag_written = _raise_flag(cfg, join, previous, matched, flag_reason)
        if flag_written:
            counters["flagged"] += 1

        alerts.append(Alert(
            rule=RULE_ID,
            # 巻き戻りは正常には起きない。閾値で段階を付けず最高で出す
            severity=3,
            player_uuid=join["uuid"],
            player_name=name,
            server=join["server"],
            item_class=item_class,
            delta=delta,
            # 「どれだけ過去に戻ったか」の幅
            window_sec=int(reverted_ms // 1000),
            summary=summary,
            evidence={
                "verdict": "rollback",
                # 判定に使った 3 行の id。あとから人間が追える最小限
                "rows": [matched["id"], previous["id"], join["id"]],
                "join": _brief(join),
                "previous": _brief(previous),
                "reverted_to": _brief(matched),
                "reverted_ms": reverted_ms,
                # エージェントが「直前はこれだったはず」と思っていた値。
                # 判定には使っていないが、食い違っていれば経路の取りこぼしが分かる
                "agent_prev_inv_hash": join["prev_inv_hash"],
                "gained": {k: round(v, 4) for k, v in gained.items()},
                "min_after_ms": min_after_ms,
                "flag": {
                    # 書けなかったときは False。制限がかかっていない可能性がある
                    "written": flag_written,
                    "source": FLAG_SOURCE_R6,
                    "reason": flag_reason,
                    # 上書きする前の行。エージェントが先に立てていたか、
                    # 一度解除された人が再び引っかかったかがここで分かる
                    "before": flag_before,
                },
                "dump_command": f"{DUMP_HINT} {join['id']}",
                "clear_command": CLEAR_HINT,
                "note": (
                    "証拠のアイテムそのもの（evidence 列 MEDIUMBLOB）は Python から "
                    "読んでいない。lib/db.py は docker exec 越しの mysql -B なので "
                    "バイナリが壊れる。中身が要るときは Java 側の "
                    f"{DUMP_HINT} <id> を使うこと"
                ),
            },
        ))

    # ★ エージェント（source='agent'）が立てたフラグを、R6 が今回の入室では
    #   裏付けられなかった人。自動解除はしない（_dispute_alert のコメント）。
    #   巻き戻りを確定した人は既に source='r6' へ格上げ済みなので対象外
    for uuid, (join, verdict) in unresolved.items():
        if uuid in rolled_back:
            continue
        flag = flags.get(uuid)
        if not flag or not flag["active"] or flag["source"] != FLAG_SOURCE_AGENT:
            continue
        counters["disputed"] += 1
        name = names.get(_plain(uuid)) or uuid
        alerts.append(_dispute_alert(join, name, flag, verdict))

    log.info("R6: 判定 %d 件（正常 %d / 巻き戻り %d / 判断不能 %d / 変化のみ %d / 除外 %d）"
             " フラグ %d 件、エージェントのフラグを裏付けられず %d 件",
             len(candidates), counters["normal"], counters["rollback"],
             counters["unknown"], counters["changed"], counters["skipped"],
             counters["flagged"], counters["disputed"])

    if cfg.dry_run:
        # --dry-run では SELECT しか流れない。判定の内訳をその場で見せる
        print(f"--- R6 巻き戻り検知 dry-run: 対象 {len(candidates)} 件"
              f" / 正常 {counters['normal']}"
              f" / 巻き戻り {counters['rollback']}"
              f" / 判断不能 {counters['unknown']}"
              f" / 正常な変化 {counters['changed']}"
              f" / 判定外 {counters['skipped']}"
              f" / フラグ未書き込み（dry-run） {counters['rollback']}"
              f" / エージェントのフラグ未確定 {counters['disputed']} ---")

    return alerts
