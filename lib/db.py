# ============================================================
#  dupewatch - MySQL アクセスと状態ファイル
#
#  ホストに MySQL クライアントは入っていないので、コンテナの中の mysql を
#  `docker exec` 越しに叩く。ドライバは使わない（pip が使えないため）。
#
#  ★ パスワードを argv に置かない。
#    `docker exec -e MYSQL_PWD <container>` と値を伴わない形で渡し、値は
#    docker クライアント自身の環境変数から継承させる。こうするとコマンド行
#    （= ps で誰にでも見える）にはキー名しか出ない。
# ============================================================

from __future__ import annotations

import json
import logging
import os
import subprocess
import tempfile
from pathlib import Path

from .config import Config

log = logging.getLogger("dupewatch.db")

# mysql の応答待ち。CoreProtect の大きい表を舐める問い合わせがあるので余裕をとる
QUERY_TIMEOUT_SEC = 60


class DBError(RuntimeError):
    """MySQL の呼び出しに失敗したときに投げる。メッセージに秘匿値を入れないこと"""


def _argv(cfg: Config, db: str) -> list[str]:
    return [
        "docker", "exec", "-i",
        # 値を書かない -e は「docker クライアントの環境から同名の値を引き継ぐ」指定
        "-e", "MYSQL_PWD",
        cfg.mysql_container,
        "mysql",
        "-N",                              # 見出し行を出さない
        "-B",                              # タブ区切りのバッチ出力
        "--default-character-set=utf8mb4",
        f"-u{cfg.mysql_user}",
        db,
    ]


def _env(cfg: Config) -> dict[str, str]:
    env = dict(os.environ)
    env["MYSQL_PWD"] = cfg.mysql_password
    return env


def _sanitize(text: str, cfg: Config) -> str:
    """ログに出す前に、万一混じっているかもしれない秘匿値を潰す"""
    out = text
    if cfg.mysql_password:
        out = out.replace(cfg.mysql_password, "***")
    if cfg.discord_webhook_url:
        out = out.replace(cfg.discord_webhook_url, "***")
    return out.strip()


def _unescape(value: str) -> str:
    """mysql のバッチ出力のエスケープを戻す。

    バッチモードでは値の中のタブ・改行・バックスラケッシュが `\\t` `\\n` `\\\\`
    として出力される。SNBT や JSON をそのまま扱うのでここで元に戻しておく。
    """
    if "\\" not in value:
        return value
    out: list[str] = []
    i = 0
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            nxt = value[i + 1]
            out.append({"t": "\t", "n": "\n", "r": "\r", "0": "\0", "\\": "\\"}.get(nxt, nxt))
            i += 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _run(sql: str, cfg: Config, db: str) -> str:
    try:
        proc = subprocess.run(
            _argv(cfg, db) + ["-e", sql],
            env=_env(cfg),
            capture_output=True,
            text=True,
            timeout=QUERY_TIMEOUT_SEC,
        )
    except subprocess.TimeoutExpired as exc:
        raise DBError(f"MySQL の応答が {QUERY_TIMEOUT_SEC} 秒以内に返りませんでした (db={db})") from exc
    except OSError as exc:
        raise DBError(f"docker exec を起動できませんでした: {exc}") from exc

    stderr = _sanitize(proc.stderr or "", cfg)
    if proc.returncode != 0:
        if stderr:
            log.error("MySQL エラー (db=%s): %s", db, stderr)
        raise DBError(f"MySQL がエラーを返しました (db={db}, rc={proc.returncode})")
    if stderr:
        # 警告のみ（例: 一時表の作成に関する注意）はログに残して続行する
        log.debug("MySQL の警告 (db=%s): %s", db, stderr)
    return proc.stdout or ""


def query(sql: str, cfg: Config, db: str = "minecraft") -> list[list[str]]:
    """SELECT を実行して行の配列を返す。値は文字列、SQL の NULL は None。

    複数の文を `;` で並べてもよい。その場合は全部の結果が続けて返る。
    """
    out = _run(sql, cfg, db)
    rows: list[list[str]] = []
    for line in out.split("\n"):
        if line == "":
            continue
        rows.append([None if cell == "NULL" else _unescape(cell) for cell in line.split("\t")])
    return rows


def execute(sql: str, cfg: Config, db: str = "minecraft") -> None:
    """INSERT / UPDATE / DELETE を実行する。

    --dry-run のときは書き込みを一切行わない。ルール側が直接この関数を呼んでも
    誤って本番の表に触らないよう、ここで止める。
    """
    if cfg.dry_run:
        log.info("[dry-run] 書き込みを飛ばしました (db=%s): %s", db, _oneline(sql))
        return
    _run(sql, cfg, db)


def _oneline(sql: str, limit: int = 200) -> str:
    s = " ".join(sql.split())
    return s if len(s) <= limit else s[:limit] + "…"


def quote(value) -> str:
    """SQL の文字列リテラルに変換する。None は NULL、数値はそのまま。

    値は CoreProtect のログやアイテムの NBT から来るので、必ずこれを通すこと。
    """
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    s = str(value)
    out = (
        s.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\x00", "\\0")
        .replace("\x1a", "\\Z")
    )
    return f"'{out}'"


# ------------------------------------------------------------
#  状態ファイル（前回どこまで見たか、直近の通知はいつか）
# ------------------------------------------------------------

def _state_path(name: str, cfg: Config) -> Path:
    return cfg.state_dir / f"{name}.json"


def load_state(name: str, cfg: Config) -> dict:
    """state/<name>.json を読む。無い・壊れているときは空の辞書を返す"""
    path = _state_path(name, cfg)
    try:
        with path.open(encoding="utf-8") as fp:
            data = json.load(fp)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        log.warning("状態ファイルを読めませんでした (%s): %s", path, exc)
        return {}
    return data if isinstance(data, dict) else {}


def save_state(name: str, data: dict, cfg: Config) -> None:
    """state/<name>.json を書く。書き途中で落ちても壊れないよう置き換えで行う"""
    if cfg.dry_run:
        log.info("[dry-run] 状態ファイルの書き込みを飛ばしました: %s", name)
        return
    path = _state_path(name, cfg)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False, indent=1, sort_keys=True)
            fp.flush()
            os.fsync(fp.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)      # 同一ディレクトリ内なので原子的に入れ替わる
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
