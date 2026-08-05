# ============================================================
#  dupewatch - R3 インベントリ差分（本命のルール）
#
#  MySqlPlayerBridge 3.7.6 が 90 秒ごとにオンライン全員の持ち物を
#  minecraft DB へ保存している。その保存済みの中身を前回の実行時と比べて、
#  監視対象（宝石・物理通貨・魚・作物）が短時間に増えた人を拾う。
#
#  増えたこと自体は普通に起きる（採掘・釣り・収穫）。複製かどうかは
#  「CoreProtect に入手の記録が残っているか」で切り分ける。記録で説明が
#  つく増加は落とし、説明のつかない増加だけをアラートにする。
#
#  ★ 実効解像度は約 5 分。保存が 90 秒間隔なので、これより細かい時間の
#    話はできない。cron をいくら短くしても精度は上がらない。
#  ★ 初回実行時は前回の値が無い。そのときはベースラインを保存するだけで
#    アラートを出さない（全員が「増えた」ことになってしまうため）。
#  ★ CoreProtect の table-prefix はサーバーごとに違う（2026-08-05〜）。
#    テーブル名を直書きせず、必ず cfg.co_table() を通すこと。
# ============================================================

from __future__ import annotations

import logging
import time

from lib import db
from lib.notify import Alert
from lib.snbt import decode_inventory

log = logging.getLogger("dupewatch.inventory")

RULE_ID = "holdings_diff"
STATE_NAME = "holdings"

# 持ち物が入っている表と列。3 つ合わせて 1 人の所持数とする
SOURCES = (
    ("player_data_inventory", "inventory"),
    ("player_data_enderchest", "enderchest"),
    ("player_data_armor", "armor"),
)

# 監視する PDC のキー
KEY_SERVER_GEM = "mining:is_server_gem"       # 存在すればサーバー宝石
KEY_GEM_NUM = "mining:gem_num"                # 宝石の種別（INTEGER）
KEY_POUCH_STORED = "mining:pouch_stored"      # 宝石ポーチの中身の個数（INTEGER）
KEY_CURRENCY_VALUE = "domeconomy:currency_value"   # 物理通貨の額面（DOUBLE）
KEY_FISH_TYPE = "fishingsystem:item_type"     # 存在すれば魚
KEY_FISH_PRICE = "fishingsystem:final_price"  # 魚の価値（DOUBLE）
KEY_AGRI_ID = "agriculture:item_id"           # 作物などの種別（STRING）

# 監視クラスと既定の閾値。実際の値は必ず cfg.threshold() で引く
#   config.env では THRESHOLD_R3_GEM=64 のように書く
#   （下線を含むクラス名は THRESHOLD_R3__POUCH_STORED と二重下線で区切る）
#
# 既定値は 2026-08-05 時点の本番の実測から決めた（733 人・20364 スタックの全数集計）。
#   宝石     224 人が保有 / 全体 7,390 個 / 最大の保有者 931 個
#   ポーチ    23 人が保有 / 全体 1,861 個 / 最大の保有者 644 個
#   物理通貨  24 人が保有 / 全体 3,539,515 円 / 最大の保有者 1,400,000 円
#   魚       139 人が保有 / 全体 88,677 円相当 / 1 匹あたり平均 56 円
#   作物     112 人が保有 / 全体 1,607 個 / 最大の保有者 287 個
# どれも「5 分でその量が増えるのは、全体の保有量から見て説明がつかない」水準にしてある。
# 物理通貨だけは銀行からの引き出しでも正当に増えるので、運用しながら config.env で詰めること。
DEFAULT_THRESHOLDS = {
    "gem": 64.0,               # 宝石の個数（ポーチの中身を含む）
    "pouch_stored": 128.0,     # ポーチの中身だけを見た個数
    "currency": 200000.0,      # 物理通貨の額面の合計（円）。全体の 5% が 5 分で動く水準
    "fish": 5000.0,            # 魚の価値の合計（final_price の総和）。最大の保有者を超える
    "fish_count": 64.0,        # 魚の個数
    "agri": 128.0,             # 作物などの個数
}

# 個数ではなく「価値」で数えるクラス。CoreProtect が数えるのは個数なので、
# 照合するときは価値ではなく、この後ろにある item の個数の増分と突き合わせる
VALUE_CLASSES = frozenset({"currency", "fish"})

# 照合用のマテリアルを他のクラスから借りるもの。
# ポーチの中身は畳まれていて素体が分からないが、中身は宝石なので宝石の素体で照合する
# （ポーチ自身のマテリアルで照合すると、拾った記録と噛み合わない）
MATERIAL_ALIASES = {"pouch_stored": "gem", "fish_count": "fish"}

# 既定の窓。前回の実行からこれ以上空いていたら比較せずベースラインを取り直す。
# 数時間ぶりにログインした人の「増えた」は複製の証拠にならないため
DEFAULT_WINDOW_MAX_SEC = 1800.0

# 閾値の何倍から ALERT(3) に上げるか
DEFAULT_SEVERE_FACTOR = 4.0

# CoreProtect 側の入手記録が増加分のこの割合を説明できたら、正当な入手とみなす
DEFAULT_COVERAGE_RATIO = 0.5

# MySqlPlayerBridge の保存間隔（秒）。照合の窓をこのぶん前後に広げる
SYNC_DELAY_SEC = 90

# evidence に載せる内訳の上限
EVIDENCE_MATERIALS = 12


# ------------------------------------------------------------
#  集計
# ------------------------------------------------------------

def _as_float(value, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return float(default)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return float(default)
    return float(default)


def _add(table: dict, key: str, value: float) -> None:
    if value:
        table[key] = table.get(key, 0.0) + value


def _fmt(value: float) -> str:
    """人が読む数値。物理通貨は 7 桁を超えるので指数表記にしない"""
    if value == int(value):
        return f"{int(value):,}"
    return f"{value:,.2f}"


def tally(items: list[dict]) -> tuple[dict[str, float], dict[str, float],
                                      dict[str, set], dict[str, float]]:
    """アイテムの配列から「監視クラス → 数量」を作る。

    戻り値は 4 つ。
      values     閾値をかける数量。currency と fish だけは個数ではなく価値
      counts     そのクラスを構成している item の個数（CoreProtect との照合用）
      materials  そのクラスに使われている素体のマテリアル（同じく照合用）
      detail     種別ごとの内訳。evidence に出すだけで判定には使わない
    """
    values: dict[str, float] = {}
    counts: dict[str, float] = {}
    materials: dict[str, set] = {}
    detail: dict[str, float] = {}

    for item in items:
        pdc = item.get("pdc") or {}
        if not pdc:
            continue
        count = float(item.get("count") or 0)
        material = item.get("id") or ""

        def mark(item_class: str, quantity: float) -> None:
            _add(counts, item_class, count)
            if material:
                materials.setdefault(item_class, set()).add(material)
            _add(values, item_class, quantity)

        # --- 宝石 ---
        if KEY_SERVER_GEM in pdc:
            mark("gem", count)
            _add(detail, f"gem:{pdc.get(KEY_GEM_NUM, '?')}", count)

        # --- 宝石ポーチ。中身も所持数に算入する ---
        # 中身は mining:pouch_items_bin（バイト列）に畳まれていて開けないので、
        # 個数だけを mining:pouch_stored から採る。素体のマテリアルはポーチ自身の
        # ものになってしまうため、照合用の materials には入れない
        if KEY_POUCH_STORED in pdc:
            stored = _as_float(pdc[KEY_POUCH_STORED]) * count
            _add(values, "pouch_stored", stored)
            _add(counts, "pouch_stored", stored)
            _add(values, "gem", stored)          # ★ ポーチの中身も所持数に算入
            _add(counts, "gem", stored)
            _add(detail, "gem:pouch", stored)

        # --- 物理通貨。素体は全額面 gold_nugget なので個数ではなく額面で数える ---
        if KEY_CURRENCY_VALUE in pdc:
            mark("currency", _as_float(pdc[KEY_CURRENCY_VALUE]) * count)

        # --- 魚 ---
        if KEY_FISH_TYPE in pdc:
            mark("fish", _as_float(pdc.get(KEY_FISH_PRICE)) * count)
            _add(values, "fish_count", count)
            _add(counts, "fish_count", count)
            materials.setdefault("fish_count", set()).update(
                materials.get("fish", set()))

        # --- 作物など ---
        if KEY_AGRI_ID in pdc:
            mark("agri", count)
            _add(detail, f"agri:{pdc[KEY_AGRI_ID]}", count)

    return values, counts, materials, detail


# ------------------------------------------------------------
#  読み込み
# ------------------------------------------------------------

def _load_holdings(cfg) -> tuple[dict[str, list[dict]], int]:
    """全員ぶんの持ち物を読んで {uuid: [アイテム, ...]} にする。

    3 つの表のうち 1 つが読めなくても、読めた分で続ける（読めた表の数も返す）。
    """
    per_player: dict[str, list[dict]] = {}
    loaded = 0
    for table, column in SOURCES:
        try:
            rows = db.query(
                f"SELECT uuid, {column} FROM {table} "
                f"WHERE uuid IS NOT NULL AND {column} IS NOT NULL", cfg)
        except db.DBError as exc:
            log.warning("%s を読めませんでした: %s", table, exc)
            continue
        loaded += 1
        for row in rows:
            if len(row) < 2 or not row[0]:
                continue
            per_player.setdefault(row[0].strip(), []).extend(decode_inventory(row[1]))
    return per_player, loaded


def _load_names(uuids: set[str], cfg) -> dict[str, str]:
    """co_user から名前を引く。

    player_data_* には名前の列が無い（uuid と中身だけ）。CoreProtect の
    table-prefix は 2026-08-05 からサーバーごとに違うので、必ず
    cfg.co_table() で組み立てる。prefix が同じものは 1 回だけ読む。
    """
    names: dict[str, str] = {}
    if not uuids:
        return names
    wanted = {u.lower() for u in uuids}
    done: set[str] = set()
    for server in cfg.co_prefixes:
        try:
            table = cfg.co_table(server, "user")
        except Exception as exc:                        # noqa: BLE001
            log.debug("co_user のテーブル名を作れませんでした (%s): %s", server, exc)
            continue
        if table in done:
            continue
        done.add(table)
        try:
            rows = db.query(
                f"SELECT uuid, user FROM {table} WHERE uuid IS NOT NULL AND user IS NOT NULL",
                cfg)
        except db.DBError as exc:
            log.debug("%s を読めませんでした: %s", table, exc)
            continue
        for row in rows:
            if len(row) < 2 or not row[0] or not row[1]:
                continue
            key = row[0].strip().lower()
            if key in wanted:
                names.setdefault(key, row[1].strip())
    return names


# ------------------------------------------------------------
#  CoreProtect との照合
# ------------------------------------------------------------

def _acquisition_lookup():
    """rules.coreprotect.acquisition_events を取りに行く。

    別担当の実装なので、まだ配置されていないこともある。無ければ None を返して
    「照合なし」で続行する（severity は 1 段下げる）。
    """
    try:
        from rules.coreprotect import acquisition_events
    except ImportError as exc:
        log.info("照合なしで続行します（rules.coreprotect.acquisition_events が未提供）: %s", exc)
        return None
    return acquisition_events


def _fetch_acquisitions(lookup, uuid: str, now: float, elapsed: float, cfg):
    """CoreProtect 側の入手記録を取る。取れなければ None（= 照合なし）。

    戻り値は MaterialCounts（{"iron_nugget": {"pickup": 12, ...}, ...}）。
    ★ 空の記録（= 入手が無かった）と、引けなかった（= 照合できない）を
      取り違えないこと。前者は「説明がつかない」、後者は「判断できない」。
    """
    if lookup is None:
        return None
    # 保存が 90 秒間隔なので、窓の両端を広げて取りこぼしを防ぐ
    since = int(now - elapsed - SYNC_DELAY_SEC)
    until = int(now + SYNC_DELAY_SEC)
    try:
        result = lookup(uuid, since, until, cfg)
    except Exception:                                  # noqa: BLE001
        # DBError もここに来る。検知は続けるが「照合なし」として severity を下げる
        log.warning("入手記録の照合に失敗しました (%s)", uuid, exc_info=True)
        return None
    return {} if result is None else result


def _material_total(acquired, material) -> float | None:
    """1 つのマテリアルの入手量。記録が無ければ None"""
    entry = None
    if hasattr(acquired, "get"):
        # MaterialCounts は "minecraft:diamond" でも "diamond" でも引ける。
        # 素の dict を渡されたときのために、こちらでも短い形を試す
        short = str(material).strip().lower().rsplit(":", 1)[-1]
        for key in (material, short):
            entry = acquired.get(key)
            if entry is not None:
                break
    if entry is None:
        return None
    if isinstance(entry, dict):
        # {"pickup": 12, "container_take": 3, "craft": 4} の合計
        return sum(_as_float(v) for v in entry.values())
    return _as_float(entry)


def _materials_for(item_class: str, class_materials: dict[str, set]) -> set:
    """そのクラスの照合に使う素体のマテリアルを集める"""
    names = set(class_materials.get(item_class) or ())
    alias = MATERIAL_ALIASES.get(item_class)
    if alias:
        names |= set(class_materials.get(alias) or ())
    return names


def _acquired_for(acquired, materials) -> tuple[float, bool]:
    """対象マテリアルの入手量を合計する。戻り値は (合計, 数えられたか)"""
    if acquired is None or not materials:
        return 0.0, False
    total = 0.0
    for material in materials:
        value = _material_total(acquired, material)
        if value is not None:
            total += value
    return total, True


# ------------------------------------------------------------
#  本体
# ------------------------------------------------------------

def rule_holdings_diff(cfg) -> list[Alert]:
    now = time.time()
    window_max = cfg.threshold("r3.window_max_sec", DEFAULT_WINDOW_MAX_SEC)
    severe_factor = cfg.threshold("r3.severe_factor", DEFAULT_SEVERE_FACTOR)
    coverage = cfg.threshold("r3.coverage_ratio", DEFAULT_COVERAGE_RATIO)

    current, loaded = _load_holdings(cfg)
    if not loaded:
        log.warning("持ち物の表を 1 つも読めませんでした。状態は更新しません")
        return []
    if not current:
        log.warning("持ち物が 1 件も取れませんでした。状態は更新しません")
        return []

    state = db.load_state(STATE_NAME, cfg)
    previous = state.get("players")
    if not isinstance(previous, dict):
        previous = {}
    first_run = not previous

    players_now: dict[str, dict] = {}       # 今回の値。必ず保存する
    candidates: list[dict] = []             # 閾値を超えた分。後でまとめて照合する
    # クラスごとの素体のマテリアル。1 人の持ち物だけでは足りないことがある
    # （ポーチにだけ宝石がある等）ので、全員ぶんを合わせて照合に使う
    class_materials: dict[str, set] = {}

    for uuid, items in current.items():
        values, counts, materials, detail = tally(items)
        players_now[uuid] = {
            "ts": now,
            "classes": {k: round(v, 4) for k, v in values.items()},
            "counts": {k: round(v, 4) for k, v in counts.items()},
        }
        for item_class, names in materials.items():
            class_materials.setdefault(item_class, set()).update(names)

        if first_run:
            continue

        before = previous.get(uuid)
        if not isinstance(before, dict):
            continue                       # 初めて見る人。今回はベースラインだけ
        before_values = before.get("classes")
        if not isinstance(before_values, dict):
            continue
        before_counts = before.get("counts")
        if not isinstance(before_counts, dict):
            before_counts = {}
        elapsed = now - _as_float(before.get("ts"), 0.0)
        if elapsed <= 0 or elapsed > window_max:
            # 前回から離れすぎ（久しぶりのログイン等）。比較しても意味が無い
            continue

        for item_class in sorted(set(values) | set(before_values)):
            after_value = _as_float(values.get(item_class), 0.0)
            before_value = _as_float(before_values.get(item_class), 0.0)
            delta = after_value - before_value
            if delta <= 0:
                continue
            threshold = cfg.threshold(f"r3.{item_class}",
                                      DEFAULT_THRESHOLDS.get(item_class, 0.0))
            if threshold <= 0 or delta < threshold:
                continue
            candidates.append({
                "uuid": uuid,
                "item_class": item_class,
                "before": before_value,
                "after": after_value,
                "delta": delta,
                # 照合に使う増分。価値で数えるクラスは個数の増分に置き換える
                "count_delta": (_as_float(counts.get(item_class), 0.0)
                                - _as_float(before_counts.get(item_class), 0.0)),
                "threshold": threshold,
                "elapsed": elapsed,
                "detail": {k: round(v, 4) for k, v in detail.items()
                           if k.split(":", 1)[0] == item_class},
            })

    # 状態は毎回更新する（アラートの有無に関わらず次回の基準になる）
    db.save_state(STATE_NAME,
                  {"version": 1, "updated_at": now, "players": players_now}, cfg)

    if first_run:
        log.info("初回実行のためベースラインだけ保存しました（%d 人）", len(players_now))
        return []
    if not candidates:
        return []

    names = _load_names({c["uuid"] for c in candidates}, cfg)
    lookup = _acquisition_lookup()
    acquired_cache: dict[str, object] = {}

    alerts: list[Alert] = []
    for cand in candidates:
        uuid = cand["uuid"]
        item_class = cand["item_class"]
        name = names.get(uuid.lower()) or uuid   # 引けなければ UUID をそのまま名前に

        # 照合はプレイヤー単位で 1 回だけ（同じ人の複数クラスで使い回す）
        if uuid not in acquired_cache:
            acquired_cache[uuid] = _fetch_acquisitions(
                lookup, uuid, now, cand["elapsed"], cfg)
        acquired = acquired_cache[uuid]

        # 価値で数えるクラスは、CoreProtect の個数と単位が合わない。
        # 額面や単価が変わっただけ（= 個数が増えていない）なら入手では説明できない
        expected = cand["count_delta"] if item_class in VALUE_CLASSES else cand["delta"]
        materials = _materials_for(item_class, class_materials)
        total, quantified = _acquired_for(acquired, materials)

        explained = quantified and expected > 0 and total >= expected * coverage
        if explained:
            log.info("入手記録で説明がつきました: %s %s +%g（記録 %g）",
                     name, item_class, cand["delta"], total)
            continue

        severity = 3 if cand["delta"] >= cand["threshold"] * severe_factor else 2
        if acquired is None:
            severity -= 1                        # 照合できていないので断定しない
            note = "（CoreProtect 照合なし）"
        elif not materials:
            severity -= 1
            note = "（素体のマテリアルが特定できず照合不能）"
        elif not total:
            note = "（入手記録なし）"
        else:
            note = f"（入手記録 {_fmt(total)} では足りない）"
        severity = max(1, min(3, severity))

        summary = (f"{name} の {item_class} が {int(cand['elapsed'])} 秒で "
                   f"+{_fmt(cand['delta'])}"
                   f"（{_fmt(cand['before'])}→{_fmt(cand['after'])}、"
                   f"閾値 {_fmt(cand['threshold'])}）{note}")

        alerts.append(Alert(
            rule=RULE_ID,
            severity=severity,
            player_uuid=uuid,
            player_name=name,
            # player_data_* はサーバー横断で 1 レコードなので、ここでは特定できない。
            # 通知側はサーバーが None のとき全サーバーへ流す
            server=None,
            item_class=item_class,
            delta=cand["delta"],
            window_sec=int(cand["elapsed"]),
            summary=summary,
            evidence={
                "before": cand["before"],
                "after": cand["after"],
                "delta": cand["delta"],
                "count_delta": cand["count_delta"],
                "threshold": cand["threshold"],
                "elapsed_sec": int(cand["elapsed"]),
                "detail": cand["detail"],
                "correlation": {
                    "available": acquired is not None,
                    "materials": sorted(materials)[:EVIDENCE_MATERIALS],
                    "expected": expected,
                    "acquired": total if quantified else None,
                    "quantified": quantified,
                    "explained": explained,
                    "coverage_ratio": coverage,
                },
                "note": "MySqlPlayerBridge の保存は 90 秒間隔。実効解像度は約 5 分",
            },
        ))

    return alerts
