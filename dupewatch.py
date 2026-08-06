#!/usr/bin/env python3
# ============================================================
#  dupewatch - アイテム複製の監視（本番ホストの cron から実行する）
#
#  使い方
#    dupewatch.py                 全ルールを実行して結果を記録・通知する
#    dupewatch.py --dry-run       SELECT は流すが、DB 書き込みも通知もしない
#    dupewatch.py --rule <id>     指定したルールだけ実行する
#    dupewatch.py --purge         保持期間を過ぎた行を消して終了する
#    dupewatch.py -v              INFO まで出す（平常時は WARNING 以上のみ）
#
#  ★ 1 つのルールが例外を投げても、他のルールは止めない。
#  ★ 通知を出すかどうかは config.env の DUPEWATCH_SHADOW が握る（既定は影運用）。
# ============================================================

import argparse
import importlib
import logging
import sys
from pathlib import Path

# /usr/local/bin などからシンボリックリンクで呼ばれても lib / rules を見つけられるように、
# 実体のあるディレクトリを検索パスの先頭に入れておく
sys.path.insert(0, str(Path(__file__).resolve().parent))

from lib import notify  # noqa: E402
from lib.config import ConfigError  # noqa: E402
from lib import config as config_mod  # noqa: E402

log = logging.getLogger("dupewatch")

# 実行するルール。(ルール ID, モジュール, 関数名)
# ★ 関数のシグネチャは確定。fn(cfg) -> list[Alert]
RULES = [
    ("container_spike", "rules.coreprotect", "rule_container_spike"),
    ("pickup_imbalance", "rules.coreprotect", "rule_pickup_imbalance"),
    ("holdings_diff", "rules.inventory", "rule_holdings_diff"),
    ("money_velocity", "rules.economy", "rule_money_velocity"),
    # R6。dupewatch-agent が書く dupewatch_snapshot を読む。
    # エージェント未導入・schema 未適用でも黙って 0 件で戻る
    ("inventory_rollback", "rules.rollback", "rule_inventory_rollback"),
    # R8。経済の同期基盤（トリガ・刻印・engine.yml）が生きているかを毎回確かめる
    ("economy_sync", "rules.econsync", "rule_economy_sync_health"),
]

# 検知ではなく定点観測。戻り値は無く、自分で dupewatch_metrics に書く
COLLECTORS = [
    ("money_supply", "rules.economy", "record_money_supply"),
]

# --purge の保持期間（日）
#
# dupewatch_snapshot は入退出と転送のたびに 1 行増え、evidence の blob も付く。
# 放っておくと一番太るので短めにしてある。巻き戻りの判定は「直前の行」と
# 「それより古い同じハッシュ」しか見ないため、30 日あれば足りる。
# health は容量が小さいが、shadow 期間の判断材料なので snapshot より長く残す。
RETENTION_DAYS = {
    "dupewatch_alert": 90,
    "dupewatch_metrics": 365,
    "dupewatch_snapshot": 30,
    "dupewatch_session": 30,
    "dupewatch_agent_health": 90,
}

# 保持期間の判定に使う列。書いていない表は created_at を見る。
# ★ エージェント側の 3 表は ts_ms（epoch ミリ秒）が正で、created_at は
#   人が読むためだけの列。とはいえ DEFAULT で必ず入るので、掃除にはこちらを使う。
#   ts_ms で消そうとすると NOW() との比較にミリ秒への換算が要り、
#   タイムゾーンのずれを持ち込むことになる。
RETENTION_COLUMN = {"dupewatch_metrics": "taken_at"}
PURGE_BATCH = 5000


_import_failed: set[str] = set()


def _load_callable(module_name: str, func_name: str):
    """ルールを取り出す。まだ書かれていないモジュールは警告に留めて飛ばす"""
    if module_name in _import_failed:
        return None
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        # 同じモジュールを何度も警告しない（1 モジュールに複数のルールがある）
        _import_failed.add(module_name)
        log.warning("%s を読み込めません（未実装か配置漏れ）: %s", module_name, exc)
        return None
    func = getattr(module, func_name, None)
    if func is None:
        log.warning("%s に %s がありません", module_name, func_name)
        return None
    return func


def run_rules(cfg, only: str | None) -> list:
    alerts = []
    for rule_id, module_name, func_name in RULES:
        if only and only not in (rule_id, func_name, f"{module_name}.{func_name}"):
            continue
        func = _load_callable(module_name, func_name)
        if func is None:
            continue
        try:
            found = func(cfg) or []
        except Exception:
            # 1 つのルールの失敗で監視全体を落とさない
            log.exception("ルール %s が失敗しました", rule_id)
            continue
        log.info("ルール %s: %d 件", rule_id, len(found))
        alerts.extend(found)
    return alerts


def run_collectors(cfg, only: str | None) -> None:
    for rule_id, module_name, func_name in COLLECTORS:
        if only and only not in (rule_id, func_name, f"{module_name}.{func_name}"):
            continue
        if cfg.dry_run:
            log.info("[dry-run] 定点観測 %s は飛ばしました", rule_id)
            continue
        func = _load_callable(module_name, func_name)
        if func is None:
            continue
        try:
            func(cfg)
        except Exception:
            log.exception("定点観測 %s が失敗しました", rule_id)


def purge(cfg) -> None:
    """保持期間を過ぎた行を少しずつ消す。

    まとめて DELETE すると長いロックになるので LIMIT で刻む。
    """
    from lib import db

    for table, days in RETENTION_DAYS.items():
        column = RETENTION_COLUMN.get(table, "created_at")
        where = f"{column} < NOW() - INTERVAL {int(days)} DAY"

        if cfg.dry_run:
            rows = db.query(f"SELECT COUNT(*) FROM {table} WHERE {where}", cfg, cfg.alert_db)
            count = rows[0][0] if rows and rows[0] else "0"
            print(f"[dry-run] {table}: {count} 行が {days} 日より古い（削除しません）")
            continue

        total = 0
        while True:
            rows = db.query(
                f"DELETE FROM {table} WHERE {where} LIMIT {PURGE_BATCH}; SELECT ROW_COUNT();",
                cfg, cfg.alert_db,
            )
            deleted = int(rows[0][0]) if rows and rows[0] and rows[0][0] else 0
            total += deleted
            if deleted < PURGE_BATCH:
                break
        if total:
            log.info("%s から %d 行を削除しました（%d 日より古い分）", table, total, days)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv

    parser = argparse.ArgumentParser(
        prog="dupewatch",
        description="アイテム複製の監視（本番ホストの cron から実行する）",
    )
    parser.add_argument("--dry-run", action="store_true",
                        help="SELECT は流すが、DB 書き込みと通知は一切しない")
    parser.add_argument("--purge", action="store_true",
                        help="保持期間を過ぎた行を削除して終了する")
    parser.add_argument("--rule", metavar="ID", help="指定したルールだけ実行する")
    parser.add_argument("--config", metavar="PATH", help="config.env の場所")
    parser.add_argument("-v", "--verbose", action="store_true", help="INFO まで出す")
    args = parser.parse_args(argv)

    # cron から呼ばれるので平常時は静かに。stderr に出したものは cron が拾う
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        cfg = config_mod.load(argv)
    except ConfigError as exc:
        log.error("%s", exc)
        return 1

    if args.purge:
        try:
            purge(cfg)
        except Exception:
            log.exception("purge に失敗しました")
            return 1
        return 0

    log.info("開始: %r", cfg)

    run_collectors(cfg, args.rule)
    alerts = run_rules(cfg, args.rule)

    if not alerts:
        log.info("検知なし")
        return 0

    try:
        notify.dispatch(alerts, cfg)
    except Exception:
        log.exception("通知処理に失敗しました")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
