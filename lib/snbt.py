# ============================================================
#  dupewatch - SNBT（Minecraft の文字列 NBT 表記）の読み取り
#
#  MySqlPlayerBridge 3.7.6 は 90 秒ごとにオンライン全員の持ち物を
#  minecraft DB の player_data_inventory / _enderchest / _armor へ保存する。
#  列の中身は Base64 で、デコードすると SNBT になる。実物の形は
#
#    {items:[{DataVersion:4435,Slot:0,count:2,id:"minecraft:stick"},
#            {DataVersion:4435,Slot:1,components:{
#               "minecraft:custom_data":{PublicBukkitValues:{
#                  "mining:gem_num":1,"mining:is_server_gem":1b}},
#               ...},count:1,id:"minecraft:iron_nugget"}],size:43}
#
#  持ち物が空のときは {size:43} のように items ごと無い。
#  PDC（プラグインが付けた値）は components."minecraft:custom_data".PublicBukkitValues に
#  丸ごと入っている。
#
#  ★ ここは完全な SNBT パーサではない。監視に必要な id / count / PDC が
#    取れれば十分で、壊れた入力では例外を投げずに空リストを返す。
#    監視が本体を止めてはいけないため。
# ============================================================

from __future__ import annotations

import base64
import binascii
import logging
import re

log = logging.getLogger("dupewatch.snbt")

# 入れ子の上限。壊れた（あるいは細工された）入力で再帰が深くなるのを止める
MAX_DEPTH = 64

# アイテムの入れ子（シュルカー箱・バンドル）をどこまで開くか
MAX_NEST = 4

_WS = " \t\r\n"

# スカラー値の終わり。`:` は入れない（`agriculture:broccoli` のような
# クォート無しの名前空間付き文字列を途中で切ってしまうため）
_SCALAR_STOP = frozenset(",{}[]" + _WS)

# クォート無しのキーの終わり。こちらは `:` で切る
_KEY_STOP = frozenset(":,{}[]" + _WS)

# 型サフィックス。1b / 2s / 3L は整数、4.5f / 6.7d は浮動小数
_INT_SUFFIX = "bBsSlL"
_FLOAT_SUFFIX = "fFdD"

_INT_RE = re.compile(r"^[+-]?[0-9]+[bBsSlL]?$")
_FLOAT_RE = re.compile(r"^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[fFdD]?$")

# 配列リテラルの型プレフィクス。実データでは [B;0B,0B,1B,...] の形で出る
# （mining:pouch_items_bin が BYTE_ARRAY のため）
_ARRAY_PREFIX_RE = re.compile(r"[ \t\r\n]*[BILbil][ \t\r\n]*;")

_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f",
            "\\": "\\", '"': '"', "'": "'", "/": "/"}

# アイテムの配列が入っているキー。items が今の形、Items は 1.20 以前の形
_ITEMS_KEYS = ("items", "Items")

# PDC の置き場所
_CUSTOM_DATA_KEYS = ("minecraft:custom_data", "custom_data")
_PBV_KEY = "PublicBukkitValues"

# 中に別のアイテムを抱えるコンポーネント
_NESTED_ITEM_LISTS = ("minecraft:bundle_contents",)
_NESTED_SLOT_LISTS = ("minecraft:container",)


class SnbtError(ValueError):
    """SNBT として読めなかったときに投げる。decode_inventory の中で握る"""


# ------------------------------------------------------------
#  パーサ本体
# ------------------------------------------------------------

class _Parser:
    """SNBT を再帰下降で読む。読めた分だけを Python の値に落とす"""

    __slots__ = ("text", "pos", "size")

    def __init__(self, text: str):
        self.text = text
        self.pos = 0
        self.size = len(text)

    # --- 補助 ---

    def _skip_ws(self) -> None:
        text, size = self.text, self.size
        while self.pos < size and text[self.pos] in _WS:
            self.pos += 1

    def _peek(self) -> str | None:
        return self.text[self.pos] if self.pos < self.size else None

    # --- 値 ---

    def parse(self):
        value = self._value(0)
        # 末尾に余分なものが付いていても、読めた分は返す（監視は止めない）
        return value

    def _value(self, depth: int):
        if depth > MAX_DEPTH:
            raise SnbtError(f"入れ子が深すぎます（{MAX_DEPTH} 段）")
        self._skip_ws()
        ch = self._peek()
        if ch is None:
            raise SnbtError("値が来る前に文字列が終わりました")
        if ch == "{":
            return self._compound(depth)
        if ch == "[":
            return self._list(depth)
        if ch in "\"'":
            return self._quoted()
        return self._scalar()

    def _compound(self, depth: int) -> dict:
        self.pos += 1                                   # '{'
        out: dict = {}
        while True:
            self._skip_ws()
            ch = self._peek()
            if ch is None:
                raise SnbtError("} が閉じていません")
            if ch == "}":
                self.pos += 1
                return out
            if ch == ",":                               # 余分なカンマは読み飛ばす
                self.pos += 1
                continue
            key = self._quoted() if ch in "\"'" else self._bare_key()
            self._skip_ws()
            if self._peek() != ":":
                raise SnbtError(f"キー {key!r} の後に : がありません")
            self.pos += 1
            out[key] = self._value(depth + 1)
            self._skip_ws()
            if self._peek() == ",":
                self.pos += 1

    def _list(self, depth: int) -> list:
        self.pos += 1                                   # '['
        # [B; [I; [L; の型プレフィクスは読み飛ばす（要素の型は値側の
        # サフィックスからも分かるので、ここでは持たない）
        m = _ARRAY_PREFIX_RE.match(self.text, self.pos)
        if m:
            self.pos = m.end()
        out: list = []
        while True:
            self._skip_ws()
            ch = self._peek()
            if ch is None:
                raise SnbtError("] が閉じていません")
            if ch == "]":
                self.pos += 1
                return out
            if ch == ",":
                self.pos += 1
                continue
            out.append(self._value(depth + 1))
            self._skip_ws()
            if self._peek() == ",":
                self.pos += 1

    def _quoted(self) -> str:
        quote = self.text[self.pos]
        self.pos += 1
        parts: list[str] = []
        text, size = self.text, self.size
        while True:
            if self.pos >= size:
                raise SnbtError("クォートが閉じていません")
            ch = text[self.pos]
            if ch == "\\":
                nxt = text[self.pos + 1] if self.pos + 1 < size else ""
                if nxt == "u" and self.pos + 6 <= size:
                    try:
                        parts.append(chr(int(text[self.pos + 2:self.pos + 6], 16)))
                        self.pos += 6
                        continue
                    except ValueError:
                        pass
                parts.append(_ESCAPES.get(nxt, nxt))
                self.pos += 2
                continue
            if ch == quote:
                self.pos += 1
                return "".join(parts)
            parts.append(ch)
            self.pos += 1

    def _bare_key(self) -> str:
        start = self.pos
        text, size = self.text, self.size
        while self.pos < size and text[self.pos] not in _KEY_STOP:
            self.pos += 1
        key = text[start:self.pos]
        if not key:
            raise SnbtError("キーが空です")
        return key

    def _scalar(self):
        start = self.pos
        text, size = self.text, self.size
        while self.pos < size and text[self.pos] not in _SCALAR_STOP:
            self.pos += 1
        raw = text[start:self.pos]
        if not raw:
            raise SnbtError("値が空です")
        return _coerce(raw)


def _coerce(raw: str):
    """クォート無しのスカラーを Python の値にする。型サフィックスは落とす"""
    low = raw.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if _INT_RE.match(raw):
        return int(raw[:-1] if raw[-1] in _INT_SUFFIX else raw)
    if _FLOAT_RE.match(raw):
        return float(raw[:-1] if raw[-1] in _FLOAT_SUFFIX else raw)
    return raw


def loads(text: str):
    """SNBT の文字列を Python の値にする。読めなければ SnbtError を投げる"""
    if not isinstance(text, str):
        raise SnbtError("文字列ではありません")
    return _Parser(text).parse()


# ------------------------------------------------------------
#  Base64 → SNBT
# ------------------------------------------------------------

def _to_snbt(blob) -> str:
    """Base64 でも SNBT でも受けて、SNBT の文字列を返す"""
    if blob is None:
        return ""
    if isinstance(blob, (bytes, bytearray)):
        text = bytes(blob).decode("utf-8", "replace")
    else:
        text = str(blob)
    stripped = text.strip()
    if not stripped:
        return ""
    if stripped[0] in "{[":
        return stripped                     # すでに SNBT
    try:
        raw = base64.b64decode(stripped, validate=False)
    except (binascii.Error, ValueError):
        return stripped                     # Base64 でなければそのまま試す
    decoded = raw.decode("utf-8", "replace").strip()
    return decoded or stripped


# ------------------------------------------------------------
#  アイテムの取り出し
# ------------------------------------------------------------

def _count_of(entry: dict) -> int:
    """個数。今の形は count、1.20 以前は Count:2b"""
    for key in ("count", "Count"):
        value = entry.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, (int, float)):
            return int(value)
        if isinstance(value, str):
            try:
                return int(float(value))
            except ValueError:
                continue
    return 1


def _pdc_of(entry: dict) -> dict:
    """PDC を丸ごと返す。無ければ空の辞書"""
    comps = entry.get("components")
    if isinstance(comps, dict):
        for key in _CUSTOM_DATA_KEYS:
            custom = comps.get(key)
            if isinstance(custom, dict):
                pbv = custom.get(_PBV_KEY)
                if isinstance(pbv, dict):
                    return pbv
    tag = entry.get("tag")                   # 1.20 以前の形
    if isinstance(tag, dict):
        pbv = tag.get(_PBV_KEY)
        if isinstance(pbv, dict):
            return pbv
    return {}


def _nested_items(entry: dict) -> list:
    """中に別のアイテムを抱えているものを取り出す。

    バンドルとシュルカー箱の中身も所持数に数えたいので開く。
    宝石ポーチは中身が mining:pouch_items_bin（バイト列）なのでここでは開けない。
    個数は mining:pouch_stored に入っているので、そちらを使うこと。
    """
    found: list = []
    comps = entry.get("components")
    if isinstance(comps, dict):
        for key in _NESTED_ITEM_LISTS:
            value = comps.get(key)
            if isinstance(value, list):
                found.extend(x for x in value if isinstance(x, dict))
        for key in _NESTED_SLOT_LISTS:
            value = comps.get(key)
            if isinstance(value, list):
                for slot in value:
                    if isinstance(slot, dict) and isinstance(slot.get("item"), dict):
                        found.append(slot["item"])
    tag = entry.get("tag")                   # 1.20 以前のシュルカー箱
    if isinstance(tag, dict):
        block = tag.get("BlockEntityTag")
        if isinstance(block, dict) and isinstance(block.get("Items"), list):
            found.extend(x for x in block["Items"] if isinstance(x, dict))
    return found


def _flatten(entry, out: list, depth: int) -> None:
    if not isinstance(entry, dict) or depth > MAX_NEST:
        return
    item_id = entry.get("id")
    if not isinstance(item_id, str) or not item_id:
        return
    out.append({"id": item_id, "count": _count_of(entry), "pdc": _pdc_of(entry)})
    for child in _nested_items(entry):
        _flatten(child, out, depth + 1)


def _collect_items(root) -> list[dict]:
    if isinstance(root, list):
        entries = root
    elif isinstance(root, dict):
        entries = None
        for key in _ITEMS_KEYS:
            value = root.get(key)
            if isinstance(value, list):
                entries = value
                break
        if entries is None:
            return []                        # {size:43} のように中身が空
    else:
        return []
    out: list[dict] = []
    for entry in entries:
        _flatten(entry, out, 0)
    return out


def decode_inventory(blob) -> list[dict]:
    """持ち物の列（Base64 か SNBT）を読んでアイテムの配列にする。

    戻り値は
      [{"id": "minecraft:gold_nugget", "count": 3,
        "pdc": {"domeconomy:currency_value": 1000.0}}, ...]
    バンドルとシュルカー箱の中身は、同じ配列に続けて入る。

    ★ 何があっても例外を投げない。読めなければ空リストを返す。
    """
    try:
        text = _to_snbt(blob)
        if not text:
            return []
        root = _Parser(text).parse()
    except Exception as exc:                 # noqa: BLE001 - 監視を止めないため全部握る
        log.debug("SNBT を読めませんでした: %s: %s", type(exc).__name__, exc)
        return []
    try:
        return _collect_items(root)
    except Exception as exc:                 # noqa: BLE001
        log.debug("アイテムを取り出せませんでした: %s: %s", type(exc).__name__, exc)
        return []
