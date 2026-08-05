# ============================================================
#  dupewatch - CoreProtect のログから見るルール
#
#  R1 rule_container_spike   10 分窓のコンテナ純取出量（取出 - 格納）が閾値超え
#  R2 rule_pickup_imbalance  自然発生しない素材の pickup - drop が閾値超え
#     acquisition_events()   R3（rules.inventory）から呼ばれる照合用の API
#
#  ★ CoreProtect の table-prefix は 2026-08-05 から 3 台で別々。
#    hub=co_hub_ / main=co_ / sigen=co_sigen_ （同じ prefix を共有すると
#    DB ロックを奪い合って 1 台が起動できなくなるため分離した）。
#    テーブル名は必ず cfg.co_table() か cfg.co_prefixes 経由で組み立てる。
#
#  ★ co_material_map の id は prefix ごとに完全に別物。
#    実測 2026-08-05: minecraft:diamond は main=228 / hub=25 / sigen=101。
#    横断で集計するときは prefix ごとに id を引き直してから UNION ALL すること。
#
#  ★ 全件スキャンさせない。co_container / co_item のインデックスは
#      (user, time) / (type, time) / (wid, x, z, time)
#    の 3 本だけで time 単独の索引が無い。必ず type か user を先に絞る。
#
#  ★ co_container.metadata は Java のシリアライズなので SQL からは読めない。
#    ここで追えるのは素体マテリアル単位の増減だけ。PDC は R3 の担当。
# ============================================================

from __future__ import annotations

import logging
import re
import time

from lib import db
from lib.notify import Alert

log = logging.getLogger("dupewatch.coreprotect")

STATE_NAME = "coreprotect"

# ------------------------------------------------------------
#  action コード（2026-08-05 に本番の実データで同定した）
# ------------------------------------------------------------
#  co_container は 0 と 1 しか出現しない（main: 0=27157 件 / 1=31728 件）
CONTAINER_TAKE = 0          # コンテナから取り出した
CONTAINER_PUT = 1           # コンテナへ入れた

#  co_item の出現値は 2/3/6/7/8/9/10 の 7 種類。
#  9 と 10 は「9=クラフト生成」と推測されていたが、実データでは逆だった。
#  ダイヤピッケル 4 本を作った瞬間の 3 行（main, time=1785938110）:
#      action=9  minecraft:diamond        12   ← 材料が消えた
#      action=9  minecraft:stick           8   ← 材料が消えた
#      action=10 minecraft:diamond_pickaxe 4   ← 成果物ができた
#  釣竿・ボート・鞍でも同じ並びを確認したので、
#      9  = クラフトで消費した材料
#      10 = クラフトで生成された成果物
#  が正しい。入手側として数えるのは 10 のほう。
ITEM_DROP = 2               # 捨てた
ITEM_PICKUP = 3             # 拾った
ITEM_THROW = 6              # 投擲（雪玉・エンダーパール等）
ITEM_SHOOT = 7              # 矢
ITEM_BREAK = 8              # 道具が壊れた
ITEM_CRAFT_CONSUME = 9      # クラフトの材料（減る側）
ITEM_CRAFT_CREATE = 10      # クラフトの成果物（増える側）

# ------------------------------------------------------------
#  監視マテリアル
# ------------------------------------------------------------
#  R1 は「まとめて動くと困る高価値品」を見る。
#  co_material_map はログに出た素材だけを遅延登録する表なので、
#  ここに書いた名前がまだ存在しないことがある。解決できないものは黙って飛ばす。
R1_MATERIALS = (
    "minecraft:diamond",
    "minecraft:diamond_block",
    "minecraft:netherite_ingot",
    "minecraft:netherite_block",
    "minecraft:netherite_scrap",
    "minecraft:ancient_debris",
    "minecraft:emerald",
    "minecraft:emerald_block",
    "minecraft:gold_ingot",
    "minecraft:gold_block",
    "minecraft:gold_nugget",
    "minecraft:iron_block",
    "minecraft:elytra",
    "minecraft:totem_of_undying",
    "minecraft:nether_star",
    "minecraft:beacon",
    "minecraft:enchanted_golden_apple",
    "minecraft:dragon_egg",
    "minecraft:shulker_shell",
)

# シュルカーボックスは 17 種（無色 + 16 色）あるので LIKE でまとめて拾う
R1_PATTERNS = ("minecraft:%shulker_box",)

#  R2 は「自然には湧かない = 増えたら必ず誰かが作ったはず」の素材だけを見る。
#    netherite_ingot  古代の残骸を精錬して合成する以外に増えない
#    shulker_box      シュルカー 2 体分の殻が要る。エンドでしか手に入らない
#    gold_nugget      物理通貨の素体。本来は両替所からしか出回らない
#                     （金鉱石やゾンビピグリンからも出るので閾値は高めに置く）
R2_MATERIALS = (
    "minecraft:netherite_ingot",
    "minecraft:gold_nugget",
)
R2_PATTERNS = ("minecraft:%shulker_box",)

# ------------------------------------------------------------
#  既定の閾値（config.env の THRESHOLD_* で上書きできる）
# ------------------------------------------------------------
#  10 分窓の純増がこの数を超えたら拾う。単位は個。
DEFAULT_R1_THRESHOLDS = {
    "diamond": 256,
    "diamond_block": 64,
    "netherite_ingot": 32,
    "netherite_block": 8,
    "netherite_scrap": 32,
    "ancient_debris": 32,
    "emerald": 512,
    "emerald_block": 64,
    "gold_ingot": 512,
    "gold_block": 64,
    "gold_nugget": 2048,
    "iron_block": 128,
    "elytra": 4,
    "totem_of_undying": 16,
    "nether_star": 4,
    "beacon": 8,
    "enchanted_golden_apple": 16,
    "dragon_egg": 1,
    "shulker_shell": 64,
    "shulker_box": 32,
}
DEFAULT_R1_FALLBACK = 512

DEFAULT_R2_THRESHOLDS = {
    "netherite_ingot": 32,
    "gold_nugget": 1024,
    "shulker_box": 16,
}
DEFAULT_R2_FALLBACK = 256

DEFAULT_WINDOW_SEC = 600            # 10 分窓
DEFAULT_MAX_LOOKBACK_SEC = 3600     # 止まっていた後でも 1 時間より前は見に行かない
DEFAULT_ALERT_FACTOR = 3.0          # 閾値の何倍で severity を 2 → 3 に上げるか

# 証拠として持ち帰る生データの行数の上限（1 件あたり）
EVIDENCE_ROW_LIMIT = 200

# prefix は config.yml から読んだ文字列なので、そのまま SQL に埋める前に検査する
_PREFIX_RE = re.compile(r"^[A-Za-z0-9_]*$")

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?"
                      r"[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}$")


# ------------------------------------------------------------
#  マテリアル名の扱い
# ------------------------------------------------------------

def normalize_material(name: str) -> str:
    """"minecraft:diamond" -> "diamond"。名前空間を落として小文字に揃える"""
    if not name:
        return ""
    s = str(name).strip().lower()
    if ":" in s:
        s = s.rsplit(":", 1)[1]
    return s


def threshold_key(material: str) -> str:
    """閾値を引くときのキー。色付きシュルカーは全部 shulker_box にまとめる"""
    short = normalize_material(material)
    if short.endswith("shulker_box"):
        return "shulker_box"
    return short


class MaterialCounts(dict):
    """マテリアル名で引ける辞書。

    キーは名前空間を落とした短い形（"diamond"）だけを持つが、
    "minecraft:diamond" や "DIAMOND" で引いても同じ値が返る。
    R3 側が素材名をどちらの形で持っているか分からないので、
    引き損ねて「入手記録が無い」と誤判定するのを防ぐための保険。
    ★ 合計を出すときはキーを普通に回してよい（重複したキーは持たない）。
    """

    def __missing__(self, key):
        norm = normalize_material(key)
        if norm != key and dict.__contains__(self, norm):
            return dict.__getitem__(self, norm)
        raise KeyError(key)

    def get(self, key, default=None):
        try:
            return self[key]
        except KeyError:
            return default

    def __contains__(self, key):
        return dict.__contains__(self, key) or dict.__contains__(self, normalize_material(key))


# ------------------------------------------------------------
#  prefix とマテリアル id の解決
# ------------------------------------------------------------

def _prefixes(cfg) -> list[tuple[str, str]]:
    """[(サーバー名, prefix), ...] を名前順で返す。おかしな prefix は捨てる"""
    out: list[tuple[str, str]] = []
    for server in sorted(cfg.co_prefixes):
        prefix = cfg.co_prefixes[server]
        if not _PREFIX_RE.match(prefix or ""):
            log.warning("CoreProtect の table-prefix が不正なので %s を飛ばします", server)
            continue
        out.append((server, prefix))
    return out


# 他のルール（rules.economy など）からも使う
prefixes = _prefixes


def _resolve_materials(cfg, names, patterns) -> dict[str, dict[int, str]]:
    """prefix ごとの {type id: マテリアル名} を 1 回の問い合わせで引く。

    co_material_map は数百行しかない小さな表なので UNION ALL でまとめて舐める。
    id が prefix ごとに違うので、必ずここを通してから type IN (...) を組むこと。
    """
    parts: list[str] = []
    for server, prefix in _prefixes(cfg):
        conds: list[str] = []
        if names:
            joined = ",".join(db.quote(n) for n in sorted(set(names)))
            conds.append(f"material IN ({joined})")
        for pattern in patterns:
            conds.append(f"material LIKE {db.quote(pattern)}")
        if not conds:
            continue
        parts.append(
            f"SELECT {db.quote(server)} AS srv, id, material "
            f"FROM {prefix}material_map WHERE {' OR '.join(conds)}"
        )
    if not parts:
        return {}

    out: dict[str, dict[int, str]] = {}
    for row in db.query(" UNION ALL ".join(parts), cfg):
        if len(row) < 3 or row[1] is None:
            continue
        try:
            out.setdefault(row[0], {})[int(row[1])] = row[2]
        except ValueError:
            continue
    return out


# ------------------------------------------------------------
#  窓の決め方
# ------------------------------------------------------------

def _window(rule: str, cfg, nominal: int) -> tuple[int, int, bool]:
    """(開始 epoch, 終了 epoch, 初回かどうか) を返す。

    前回どこまで見たかは state に持つ。cron が 5 分おき・窓が 10 分なので
    通常は窓が重なるが、重複した検知は notify 側のクールダウンが畳む。

    監視が止まっていた後は最大 MAX_LOOKBACK まで窓を伸ばす。伸ばした分だけ
    閾値も比例して上げるので（_scale）、単位時間あたりの基準は変わらない。
    """
    state = db.load_state(STATE_NAME, cfg)
    entry = state.get(rule) or {}
    now = int(time.time())

    try:
        last = int(entry.get("last_scan") or 0)
    except (TypeError, ValueError):
        last = 0

    first_run = last <= 0

    state[rule] = {"last_scan": now}
    db.save_state(STATE_NAME, state, cfg)

    if first_run:
        # 初回はベースラインを作るだけ。ここで過去分をまとめて拾うと
        # 正当な取引まで一斉にアラートになる
        return now, now, True

    max_lookback = int(cfg.threshold(f"{rule}.max_lookback_sec", DEFAULT_MAX_LOOKBACK_SEC))
    since = min(last, now - nominal)            # 最低でも nominal 秒ぶんは見る
    since = max(since, now - max_lookback)      # ただし遡りすぎない
    if since >= now:
        since = now - nominal
    return since, now, False


def _scale(since: int, until: int, nominal: int) -> float:
    """実際の窓幅 / 想定の窓幅。閾値をこの倍率で持ち上げる"""
    width = max(until - since, 1)
    return max(width / float(nominal), 1.0)


# ------------------------------------------------------------
#  集計クエリ
# ------------------------------------------------------------

def _aggregate(cfg, table: str, ids_by_server: dict[str, dict[int, str]],
               since: int, until: int, delta_expr: str, actions: tuple[int, ...],
               floor: float) -> list[dict]:
    """prefix 横断で (サーバー, プレイヤー, マテリアル) ごとの純増を出す。

    type IN (...) を先に置いて (type, time) インデックスに乗せる。
    HAVING で最小閾値未満を落としておくと、持ち帰る行がほぼゼロになる。
    """
    parts: list[str] = []
    for server, prefix in _prefixes(cfg):
        ids = ids_by_server.get(server) or {}
        if not ids:
            continue
        id_list = ",".join(str(int(i)) for i in sorted(ids))
        action_list = ",".join(str(int(a)) for a in actions)
        parts.append(
            f"SELECT {db.quote(server)} AS srv, u.rowid AS urowid, u.uuid, u.user,"
            f" t.type AS mid, m.material,"
            f" SUM({delta_expr}) AS net, COUNT(*) AS events,"
            f" MIN(t.time) AS t0, MAX(t.time) AS t1"
            f"  FROM {prefix}{table} t"
            f"  JOIN {prefix}user u ON u.rowid = t.user"
            f"  JOIN {prefix}material_map m ON m.id = t.type"
            f" WHERE t.type IN ({id_list})"
            f"   AND t.time >= {int(since)} AND t.time < {int(until)}"
            f"   AND t.action IN ({action_list})"
            f"   AND (t.rolled_back = 0 OR t.rolled_back IS NULL)"
            f" GROUP BY u.rowid, u.uuid, u.user, t.type, m.material"
            f" HAVING net >= {float(floor)!r}"
        )
    if not parts:
        return []

    rows = db.query(" UNION ALL ".join(parts), cfg)
    out: list[dict] = []
    for row in rows:
        if len(row) < 10:
            continue
        try:
            out.append({
                "server": row[0],
                "user_rowid": int(row[1]),
                "uuid": row[2] or "",
                "name": row[3] or "",
                "type_id": int(row[4]),
                "material": row[5] or "",
                "net": float(row[6] or 0),
                "events": int(row[7] or 0),
                "first_time": int(row[8] or 0),
                "last_time": int(row[9] or 0),
            })
        except (TypeError, ValueError):
            log.warning("集計結果の行を解釈できませんでした: %r", row)
    return out


def _evidence_rows(cfg, table: str, server: str, user_rowid: int, type_id: int,
                   since: int, until: int, actions: tuple[int, ...]) -> list[dict]:
    """判定に使った生の行をそのまま持ち帰る。あとから人間が追えるように"""
    prefix = dict(_prefixes(cfg)).get(server)
    if prefix is None:
        return []
    action_list = ",".join(str(int(a)) for a in actions)
    sql = (
        f"SELECT t.rowid, t.time, u.user, w.world, t.x, t.y, t.z,"
        f" m.material, t.amount, t.action"
        f"  FROM {prefix}{table} t"
        f"  JOIN {prefix}user u ON u.rowid = t.user"
        f"  JOIN {prefix}material_map m ON m.id = t.type"
        f"  LEFT JOIN {prefix}world w ON w.id = t.wid"
        f" WHERE t.user = {int(user_rowid)} AND t.type = {int(type_id)}"
        f"   AND t.time >= {int(since)} AND t.time < {int(until)}"
        f"   AND t.action IN ({action_list})"
        f"   AND (t.rolled_back = 0 OR t.rolled_back IS NULL)"
        f" ORDER BY t.time LIMIT {EVIDENCE_ROW_LIMIT}"
    )
    try:
        rows = db.query(sql, cfg)
    except db.DBError as exc:
        log.warning("証拠行の取得に失敗しました (%s/%s): %s", server, table, exc)
        return []

    out: list[dict] = []
    for row in rows:
        if len(row) < 10:
            continue
        out.append({
            "rowid": row[0], "time": row[1], "user": row[2], "world": row[3],
            "x": row[4], "y": row[5], "z": row[6],
            "material": row[7], "amount": row[8], "action": row[9],
        })
    return out


# ------------------------------------------------------------
#  R1: コンテナの純取出スパイク
# ------------------------------------------------------------

def rule_container_spike(cfg) -> list[Alert]:
    """10 分窓で、監視マテリアルのコンテナ純取出量が閾値を超えた人を拾う。

    純取出量 = SUM(action=0 なら +amount, action=1 なら -amount)。
    しまってから出しただけなら相殺されて 0 に近づく。増えっぱなしなら
    「どこかから湧いた物をコンテナ経由で流している」形になる。
    """
    nominal = int(cfg.threshold("r1.window_sec", DEFAULT_WINDOW_SEC))
    since, until, first_run = _window("r1", cfg, nominal)
    if first_run:
        log.info("R1: 初回実行なのでベースラインだけ作りました")
        return []

    ids_by_server = _resolve_materials(cfg, R1_MATERIALS, R1_PATTERNS)
    if not ids_by_server:
        log.info("R1: 監視マテリアルが co_material_map にまだ登録されていません")
        return []

    scale = _scale(since, until, nominal)
    floor = _min_threshold(cfg, "r1", ids_by_server,
                           DEFAULT_R1_THRESHOLDS, DEFAULT_R1_FALLBACK) * scale

    delta = (f"CASE WHEN t.action = {CONTAINER_TAKE} THEN t.amount "
             f"ELSE -t.amount END")
    rows = _aggregate(cfg, "container", ids_by_server, since, until, delta,
                      (CONTAINER_TAKE, CONTAINER_PUT), floor)

    alerts: list[Alert] = []
    for row in rows:
        limit = _threshold_for(cfg, "r1", row["material"],
                               DEFAULT_R1_THRESHOLDS, DEFAULT_R1_FALLBACK) * scale
        if row["net"] < limit:
            continue
        short = normalize_material(row["material"])
        alerts.append(Alert(
            rule="r1_container_spike",
            severity=_severity(cfg, "r1", row["net"], limit),
            player_uuid=row["uuid"],
            player_name=row["name"],
            server=row["server"],
            item_class=short,
            delta=row["net"],
            window_sec=until - since,
            summary=(
                f"{row['name']} が {until - since} 秒で {short} を "
                f"コンテナから純 {row['net']:g} 個取り出しました"
                f"（閾値 {limit:g} / {row['events']} 件の記録）"
            ),
            evidence={
                "window": {"since": since, "until": until, "scale": round(scale, 3)},
                "threshold": limit,
                "aggregate": row,
                "rows": _evidence_rows(cfg, "container", row["server"],
                                       row["user_rowid"], row["type_id"],
                                       since, until,
                                       (CONTAINER_TAKE, CONTAINER_PUT)),
            },
        ))
    return alerts


# ------------------------------------------------------------
#  R2: 拾得と投棄の非対称
# ------------------------------------------------------------

def rule_pickup_imbalance(cfg) -> list[Alert]:
    """自然発生しない素材に限って、10 分窓の pickup - drop を見る。

    複製は「地面に落として拾い直す」形を取ることが多く、そのときは
    pickup が drop を大きく上回る。素材を絞っているのは、普通に採掘して
    いるだけの人（cobblestone を延々拾う）を巻き込まないため。
    """
    nominal = int(cfg.threshold("r2.window_sec", DEFAULT_WINDOW_SEC))
    since, until, first_run = _window("r2", cfg, nominal)
    if first_run:
        log.info("R2: 初回実行なのでベースラインだけ作りました")
        return []

    ids_by_server = _resolve_materials(cfg, R2_MATERIALS, R2_PATTERNS)
    if not ids_by_server:
        log.info("R2: 対象マテリアルが co_material_map にまだ登録されていません")
        return []

    scale = _scale(since, until, nominal)
    floor = _min_threshold(cfg, "r2", ids_by_server,
                           DEFAULT_R2_THRESHOLDS, DEFAULT_R2_FALLBACK) * scale

    delta = (f"CASE WHEN t.action = {ITEM_PICKUP} THEN t.amount "
             f"ELSE -t.amount END")
    rows = _aggregate(cfg, "item", ids_by_server, since, until, delta,
                      (ITEM_PICKUP, ITEM_DROP), floor)

    alerts: list[Alert] = []
    for row in rows:
        limit = _threshold_for(cfg, "r2", row["material"],
                               DEFAULT_R2_THRESHOLDS, DEFAULT_R2_FALLBACK) * scale
        if row["net"] < limit:
            continue
        short = normalize_material(row["material"])
        alerts.append(Alert(
            rule="r2_pickup_imbalance",
            severity=_severity(cfg, "r2", row["net"], limit),
            player_uuid=row["uuid"],
            player_name=row["name"],
            server=row["server"],
            item_class=short,
            delta=row["net"],
            window_sec=until - since,
            summary=(
                f"{row['name']} が {until - since} 秒で {short} を "
                f"拾った分 - 捨てた分 = {row['net']:g} 個"
                f"（閾値 {limit:g} / 自然発生しない素材）"
            ),
            evidence={
                "window": {"since": since, "until": until, "scale": round(scale, 3)},
                "threshold": limit,
                "aggregate": row,
                "rows": _evidence_rows(cfg, "item", row["server"],
                                       row["user_rowid"], row["type_id"],
                                       since, until, (ITEM_PICKUP, ITEM_DROP)),
            },
        ))
    return alerts


# ------------------------------------------------------------
#  閾値まわり
# ------------------------------------------------------------

def _threshold_for(cfg, rule: str, material: str,
                   defaults: dict[str, float], fallback: float) -> float:
    key = threshold_key(material)
    return float(cfg.threshold(f"{rule}.{key}", defaults.get(key, fallback)))


def _min_threshold(cfg, rule: str, ids_by_server: dict[str, dict[int, str]],
                   defaults: dict[str, float], fallback: float) -> float:
    """今回の対象マテリアルの中で一番低い閾値。SQL の HAVING に使う"""
    values = [
        _threshold_for(cfg, rule, material, defaults, fallback)
        for ids in ids_by_server.values() for material in ids.values()
    ]
    return min(values) if values else float(fallback)


def _severity(cfg, rule: str, net: float, limit: float) -> int:
    factor = float(cfg.threshold(f"{rule}.alert_factor", DEFAULT_ALERT_FACTOR))
    return 3 if limit > 0 and net >= limit * factor else 2


# ------------------------------------------------------------
#  R3 から呼ばれる照合用 API
# ------------------------------------------------------------

def _uuid_variants(uuid: str) -> list[str]:
    """co_user.uuid はハイフンつき小文字で入っている（実測）。

    呼び出し側がどちらの形で持っていても引けるよう、両方を候補にする。
    """
    s = (uuid or "").strip()
    if not _UUID_RE.match(s):
        return []
    plain = s.replace("-", "").lower()
    dashed = f"{plain[0:8]}-{plain[8:12]}-{plain[12:16]}-{plain[16:20]}-{plain[20:32]}"
    return sorted({dashed, plain, s, s.lower()})


def _user_rowids(cfg, uuid: str) -> dict[str, int]:
    """prefix ごとの co_user.rowid を引く。同じ人でも prefix ごとに別番号"""
    variants = _uuid_variants(uuid)
    if not variants:
        log.warning("UUID の形式が不正です")
        return {}
    joined = ",".join(db.quote(v) for v in variants)

    parts = [
        f"SELECT {db.quote(server)} AS srv, rowid FROM {prefix}user "
        f"WHERE uuid IN ({joined}) ORDER BY rowid DESC LIMIT 1"
        for server, prefix in _prefixes(cfg)
    ]
    if not parts:
        return {}

    out: dict[str, int] = {}
    try:
        rows = db.query(" UNION ALL ".join(f"({p})" for p in parts), cfg)
    except db.DBError as exc:
        log.warning("co_user の解決に失敗しました: %s", exc)
        return {}
    for row in rows:
        if len(row) < 2 or row[1] is None:
            continue
        try:
            out[row[0]] = int(row[1])
        except ValueError:
            continue
    return out


def acquisition_events(uuid: str, since: int, until: int, cfg) -> dict:
    """指定プレイヤーの [since, until) における「正当な入手イベント」を数える。

    戻り値は
        {"diamond": {"pickup": 12, "container_take": 3, "craft": 4}, ...}
    キーは名前空間を落とした短い形だが、MaterialCounts なので
    "minecraft:diamond" で引いても同じ値が返る。

    R3（rules.inventory）はインベントリの差分と突き合わせて
    「増えたのに入手記録が無い」を判定する。3 prefix を横断して数えるので、
    サーバーをまたいで持ち込んだ分もここに出る。

    ★ シグネチャは固定。since / until は unix epoch 秒（co_*.time と同じ基準）。
    ★ craft は action=10（成果物）。9 は材料が減る側なので数えない。
    """
    rowids = _user_rowids(cfg, uuid)
    if not rowids:
        return MaterialCounts()

    since = int(since)
    until = int(until)
    if until <= since:
        return MaterialCounts()

    parts: list[str] = []
    for server, prefix in _prefixes(cfg):
        rowid = rowids.get(server)
        if rowid is None:
            continue
        # (user, time) インデックスに乗せるため user を先に固定する
        window = (f"t.user = {int(rowid)} AND t.time >= {since} AND t.time < {until}"
                  f" AND (t.rolled_back = 0 OR t.rolled_back IS NULL)")
        parts.append(
            f"SELECT m.material, 'pickup' AS kind, SUM(t.amount) AS total"
            f"  FROM {prefix}item t JOIN {prefix}material_map m ON m.id = t.type"
            f" WHERE {window} AND t.action = {ITEM_PICKUP}"
            f" GROUP BY m.material"
        )
        parts.append(
            f"SELECT m.material, 'craft' AS kind, SUM(t.amount) AS total"
            f"  FROM {prefix}item t JOIN {prefix}material_map m ON m.id = t.type"
            f" WHERE {window} AND t.action = {ITEM_CRAFT_CREATE}"
            f" GROUP BY m.material"
        )
        parts.append(
            f"SELECT m.material, 'container_take' AS kind, SUM(t.amount) AS total"
            f"  FROM {prefix}container t JOIN {prefix}material_map m ON m.id = t.type"
            f" WHERE {window} AND t.action = {CONTAINER_TAKE}"
            f" GROUP BY m.material"
        )

    if not parts:
        return MaterialCounts()

    # ★ db.DBError はここで握り潰さない。引けなかったことを「0 件」と
    #   取り違えると、R3 側が「入手記録が無い」と誤判定してしまう
    rows = db.query(" UNION ALL ".join(parts), cfg)

    result = MaterialCounts()
    for row in rows:
        if len(row) < 3 or row[0] is None:
            continue
        material = normalize_material(row[0])
        kind = row[1]
        try:
            total = int(float(row[2] or 0))
        except (TypeError, ValueError):
            continue
        entry = result.setdefault(
            material, {"pickup": 0, "container_take": 0, "craft": 0})
        if kind in entry:
            entry[kind] += total
    return result
