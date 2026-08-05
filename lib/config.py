# ============================================================
#  dupewatch - 設定の読み込み
#
#  実行環境: 本番ホストの root / Python 3.12 / 標準ライブラリのみ
#
#  設定は config.env（KEY=value のプレーンなファイル。シェルの source でも
#  読める形）から読む。同名の環境変数があればそちらを優先する。
#
#  ★ MySQL の資格情報はこのリポジトリに置かない。
#    config.env に無ければ main の CoreProtect の設定から拾う（下の解決順を参照）。
#    拾った値はログにも標準出力にも例外メッセージにも出さない。
# ============================================================

from __future__ import annotations

import argparse
import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

# 既定値。config.env で上書きできる
DEFAULT_BASE_DIR = Path("/opt/dupewatch")
DEFAULT_VOLUME_ROOT = Path("/var/lib/pterodactyl/volumes")
DEFAULT_MYSQL_CONTAINER = "minecraft-mysql"
DEFAULT_COOLDOWN_SEC = 600

# Pterodactyl Wings のコンテナ名 = サーバー UUID
DEFAULT_SERVERS = {
    "hub": "a52e8c44-3114-4e49-a364-bef5f723093a",
    "main": "e925138b-015a-4c1d-9fa9-38b305d67443",
    "sigen": "264a4b1a-124b-4ffa-8e1d-4360d2682fbc",
}

# 資格情報のフォールバック元。main の CoreProtect は必ず MySQL を向いている
COREPROTECT_CONFIG_REL = "plugins/CoreProtect/config.yml"

# config.yml から拾う行。YAML パーサは標準ライブラリに無いので正規表現で取る。
# 例) mysql-username: minecraft
_CP_USER_RE = re.compile(r"^\s*mysql-username\s*:\s*(.*?)\s*$", re.MULTILINE)
_CP_PASS_RE = re.compile(r"^\s*mysql-password\s*:\s*(.*?)\s*$", re.MULTILINE)
_CP_PREFIX_RE = re.compile(r"^\s*table-prefix\s*:\s*(.*?)\s*$", re.MULTILINE)

# CoreProtect の table-prefix は 2026-08-05 からサーバーごとに分かれている。
# 同じ prefix を複数台で共有するとデータベースロックを奪い合って1台が起動できなくなるため。
# 実際の値は各サーバーの config.yml から読む（ここは読めなかったときの保険）。
#   → （内部ドキュメント）
FALLBACK_CO_PREFIXES = {
    "hub": "co_hub_",
    "main": "co_",          # 旧テーブルを引き継いでいる。co_block 515万行
    "sigen": "co_sigen_",
}

# config.env の 1 行。`export KEY=value` も受ける
_ENV_LINE_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$")

_TRUE_WORDS = {"1", "true", "yes", "on", "y"}
_FALSE_WORDS = {"0", "false", "no", "off", "n"}


class ConfigError(RuntimeError):
    """設定が足りない・壊れているときに投げる。メッセージに秘匿値を入れないこと"""


@dataclass(repr=False)
class Config:
    shadow: bool                    # True の間は記録するだけで通知しない（安全側）
    dry_run: bool                   # SELECT は流すが DB 書き込みも通知もしない
    base_dir: Path
    state_dir: Path
    alert_dir: Path
    mysql_container: str
    mysql_user: str
    mysql_password: str = field(repr=False)     # 秘匿。__repr__ でマスクする
    servers: dict[str, str]         # {"hub": "<uuid>", ...}
    volume_root: Path
    discord_webhook_url: str | None = field(repr=False)  # 秘匿
    cooldown_sec: int
    thresholds: dict[str, float]
    co_prefixes: dict[str, str]     # {"hub": "co_hub_", "main": "co_", ...} サーバーごとに違う
    alert_db: str = "minecraft"     # dupewatch_alert / dupewatch_metrics を置く DB

    def co_table(self, server: str, table: str) -> str:
        """CoreProtect のテーブル名を組み立てる。co_table("sigen", "block") -> "co_sigen_block"

        prefix はサーバーごとに違うので、テーブル名を直書きしないこと。
        横断で集計するときは co_prefixes を回して UNION ALL する。
        """
        prefix = self.co_prefixes.get(server)
        if prefix is None:
            raise ConfigError(f"CoreProtect の table-prefix が未解決: {server}")
        return prefix + table

    def threshold(self, key: str, default: float) -> float:
        """閾値を引く。config.env では THRESHOLD_R1_DIAMOND=128 のように書く。

        シェルの変数名にドットは使えないので、`r1.diamond` は `R1_DIAMOND`
        （または明示的に `R1__DIAMOND`）と書く。どちらの書き方でも引けるよう、
        引く側でも候補を順に当てる。
        """
        for candidate in (key, key.replace(".", "_"), key.replace(".", "__")):
            if candidate in self.thresholds:
                return self.thresholds[candidate]
        return float(default)

    def volume(self, server: str) -> Path:
        """サーバー名（hub/main/sigen）からボリュームのパスを返す"""
        uuid = self.servers.get(server)
        if not uuid:
            raise ConfigError(f"未知のサーバー名です: {server}")
        return self.volume_root / uuid

    def __repr__(self) -> str:
        # 秘匿値は必ずマスクする。ログに Config をそのまま出しても漏れないように
        return (
            "Config("
            f"shadow={self.shadow}, dry_run={self.dry_run}, "
            f"base_dir={self.base_dir!s}, mysql_container={self.mysql_container!r}, "
            f"mysql_user={self.mysql_user!r}, mysql_password={_mask(self.mysql_password)}, "
            f"servers={sorted(self.servers)}, volume_root={self.volume_root!s}, "
            f"discord_webhook_url={_mask(self.discord_webhook_url)}, "
            f"cooldown_sec={self.cooldown_sec}, thresholds={len(self.thresholds)}件, "
            f"alert_db={self.alert_db!r})"
        )


def _mask(value: str | None) -> str:
    """秘匿値の表示用。設定済みかどうかだけが分かればよい"""
    return "<未設定>" if not value else "<設定済み>"


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    v = value.strip().lower()
    if v in _TRUE_WORDS:
        return True
    if v in _FALSE_WORDS:
        return False
    return default


def _strip_quotes(value: str) -> str:
    """`KEY="値"` / `KEY='値'` の引用符を外す。行末コメントも落とす"""
    v = value.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        return v[1:-1]
    # 引用されていない値に限り ` #` 以降をコメントとして捨てる
    idx = v.find(" #")
    if idx >= 0:
        v = v[:idx].rstrip()
    return v


def parse_env_file(path: Path) -> dict[str, str]:
    """config.env を読む。ファイルが無ければ空の辞書を返す"""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        m = _ENV_LINE_RE.match(s)
        if m:
            values[m.group(1)] = _strip_quotes(m.group(2))
    return values


def _find_config_file(explicit: str | None) -> Path:
    """config.env の場所を決める。--config > 環境変数 > スクリプト隣 > base_dir"""
    if explicit:
        return Path(explicit)
    if os.environ.get("DUPEWATCH_CONFIG"):
        return Path(os.environ["DUPEWATCH_CONFIG"])
    here = Path(__file__).resolve().parent.parent / "config.env"
    if here.is_file():
        return here
    return DEFAULT_BASE_DIR / "config.env"


def _read_coreprotect_credentials(volume_root: Path, main_uuid: str) -> tuple[str | None, str | None]:
    """main の CoreProtect の設定から MySQL の user / password を拾う。

    YAML パーサは標準ライブラリに無いので行を正規表現で取る。
    読めなければ (None, None) を返すだけで、内容は一切ログに出さない。
    """
    path = volume_root / main_uuid / COREPROTECT_CONFIG_REL
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None, None
    user_m = _CP_USER_RE.search(text)
    pass_m = _CP_PASS_RE.search(text)
    user = _strip_quotes(user_m.group(1)) if user_m else None
    password = _strip_quotes(pass_m.group(1)) if pass_m else None
    return (user or None), (password or None)


def _read_co_prefixes(volume_root: Path, servers: dict[str, str],
                      env: dict[str, str], log: logging.Logger) -> dict[str, str]:
    """各サーバーの CoreProtect config.yml から table-prefix を読む。

    2026-08-05 に3台で別々の prefix に分けたので、決め打ちにしない。
    優先順は config.env の CO_PREFIX_<SERVER> > 実サーバーの config.yml > FALLBACK_CO_PREFIXES。

    重複していると CoreProtect 側でロックの奪い合いが起きて1台が落ちるので、警告を出す。
    """
    prefixes: dict[str, str] = {}
    for name, uuid in servers.items():
        override = env.get(f"CO_PREFIX_{name.upper()}")
        if override:
            prefixes[name] = override
            continue
        path = volume_root / uuid / COREPROTECT_CONFIG_REL
        value = None
        try:
            m = _CP_PREFIX_RE.search(path.read_text(encoding="utf-8", errors="replace"))
            if m:
                value = _strip_quotes(m.group(1)) or None
        except OSError:
            pass
        if value is None:
            value = FALLBACK_CO_PREFIXES.get(name)
            log.warning("CoreProtect の table-prefix を %s から読めなかった。既定値 %r を使う",
                        name, value)
        if value is None:
            raise ConfigError(f"CoreProtect の table-prefix が決まらない: {name}")
        prefixes[name] = value

    dupes = {p for p in prefixes.values() if list(prefixes.values()).count(p) > 1}
    if dupes:
        log.warning(
            "CoreProtect の table-prefix が重複している: %s。"
            "同じ prefix を複数台で共有すると DB ロックを奪い合って1台が起動できなくなる",
            ", ".join(sorted(dupes)))
    return prefixes


def _collect_thresholds(values: dict[str, str]) -> dict[str, float]:
    """THRESHOLD_ で始まる項目を閾値として集める。

    THRESHOLD_R1_DIAMOND=128 は `r1_diamond` / `r1.diamond` の両方で引ける。
    アイテム名に下線が入る場合（shulker_box など）は
    THRESHOLD_R1__SHULKER_BOX のように二重下線で区切りを明示する。
    """
    thresholds: dict[str, float] = {}
    for key, raw in values.items():
        if not key.startswith("THRESHOLD_"):
            continue
        try:
            num = float(raw)
        except ValueError:
            # 数値でない閾値は無視する（起動を止めるほどのことではない）
            continue
        name = key[len("THRESHOLD_"):].lower()
        for alias in (name, name.replace("__", "."), name.replace("_", ".")):
            thresholds.setdefault(alias, num)
    return thresholds


def load(argv: list[str] | None = None) -> Config:
    """config.env と環境変数、コマンドライン引数から Config を組み立てる。

    ここでは --dry-run / --config だけを見る（未知の引数は無視する）ので、
    呼び出し側は自前の argparse を別に持ってよい。
    """
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--config")
    args, _unknown = parser.parse_known_args([] if argv is None else argv)

    config_path = _find_config_file(args.config)
    file_values = parse_env_file(config_path)

    def get(key: str, default: str | None = None) -> str | None:
        # 実環境の環境変数を優先し、無ければ config.env、それも無ければ既定値
        if key in os.environ:
            return os.environ[key]
        return file_values.get(key, default)

    base_dir = Path(get("DUPEWATCH_BASE_DIR", str(DEFAULT_BASE_DIR)))
    volume_root = Path(get("VOLUME_ROOT", str(DEFAULT_VOLUME_ROOT)))

    servers = dict(DEFAULT_SERVERS)
    for name in list(servers):
        override = get(f"SERVER_{name.upper()}")
        if override:
            servers[name] = override

    # --- MySQL 資格情報 ---
    # 1. config.env / 環境変数
    # 2. main の CoreProtect の設定
    # 3. 取れなければエラー
    user = get("MYSQL_USER")
    password = get("MYSQL_PASSWORD")
    if not user or not password:
        cp_user, cp_pass = _read_coreprotect_credentials(volume_root, servers["main"])
        user = user or cp_user
        password = password or cp_pass
    if not user or not password:
        cp_path = volume_root / servers["main"] / COREPROTECT_CONFIG_REL
        raise ConfigError(
            "MySQL の資格情報が解決できません。"
            f"{config_path} に MYSQL_USER / MYSQL_PASSWORD を書くか、"
            f"{cp_path} が読める状態か確認してください"
        )

    try:
        cooldown_sec = int(get("COOLDOWN_SEC", str(DEFAULT_COOLDOWN_SEC)))
    except ValueError:
        cooldown_sec = DEFAULT_COOLDOWN_SEC

    webhook = get("DISCORD_WEBHOOK_URL") or None

    # CoreProtect の table-prefix は3台で別々。実サーバーの設定から読む
    co_prefixes = _read_co_prefixes(
        volume_root, servers,
        {k: v for k, v in ((k, get(k)) for k in
                           (f"CO_PREFIX_{n.upper()}" for n in servers)) if v},
        logging.getLogger("dupewatch"))

    return Config(
        # 既定は True（安全側）。明示的に 0 を書いたときだけ通知を有効にする
        shadow=_parse_bool(get("DUPEWATCH_SHADOW"), True),
        dry_run=bool(args.dry_run),
        base_dir=base_dir,
        state_dir=Path(get("DUPEWATCH_STATE_DIR", str(base_dir / "state"))),
        alert_dir=Path(get("DUPEWATCH_ALERT_DIR", str(base_dir / "alerts"))),
        mysql_container=get("MYSQL_CONTAINER", DEFAULT_MYSQL_CONTAINER),
        mysql_user=user,
        mysql_password=password,
        servers=servers,
        volume_root=volume_root,
        discord_webhook_url=webhook,
        cooldown_sec=cooldown_sec,
        thresholds=_collect_thresholds(file_values),
        co_prefixes=co_prefixes,
        alert_db=get("DUPEWATCH_DB", "minecraft"),
    )
