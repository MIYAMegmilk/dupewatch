# dupewatch — アイテムの異常な増え方を検知する

**やること: 5分おきに「誰がいつ何個増やしたか」を数え、説明のつかない増え方だけを知らせる。**

止めない。没収しない。BAN しない。ロールバックもしない。**気づかせるだけ。**
誤検知で普通のプレイヤーが被害を受けないようにするため、意図的にそう作ってある。

## なぜ Minecraft の外で動くのか

必要なデータは**すでに勝手に溜まっている**。集め直す必要がない。

| 元データ | 何が入っているか |
|---|---|
| **CoreProtect-CE 23.2** | 誰がチェストから何を出し入れしたか、何を拾って捨てたか。1日 co_item 約27.7万行 / co_container 約5万行 |
| **MySqlPlayerBridge 3.7.6** | 90秒ごとの全員の持ち物のスナップショット。**PDC 込み**。全602人で 2.5MB |
| **ExcellentEconomy** | 全取引が `operations.log` に平文1行ずつ |

dupewatch はこれを**読むだけ**。プラグインを1本も足さないので、**MC 本体への追加負荷はゼロ**。

## 検知ルール

| ID | 何を見るか | 元データ |
|---|---|---|
| **R1** | 高価値マテリアルのコンテナ純取出スパイク（10分窓） | `co_container` |
| **R2** | drop 無し pickup の不均衡。自然に湧かない素材だけ | `co_item` |
| **R3** | **本命。** 持ち物の差分を取り、増えたぶんに対応する入手記録が CoreProtect にあるか照合。**説明のつかない増加だけ**を拾う | `player_data_*` × CoreProtect |
| **R4** | プレイヤー別の所持金の増加速度 | `operations.log` |
| **R5** | マネーサプライの総量を記録（アラートは出さない。Grafana 用） | 同上 |
| **R6** | 入室時の持ち物が「最新ではない過去のスナップショット」と完全一致したら巻き戻り。直前行が無ければ**潔白ではなく判断不能** | `dupewatch_snapshot`（dupewatch-agent が書く） |
| **R8** | **経済の同期基盤が生きているか。** 同期トリガ2本の存在、直近1時間の更新に `ServerId` が刻まれているか、3台の `Sync_Interval` / `ServerId` / `Type`。無言で片肺になる故障を拾う | `s2_Minecraft` の `information_schema` / `engine.yml` |

R3 が中心。普通に採掘・釣り・チェストからの引き出しをしている人は CoreProtect に必ず記録が残るので、
**そもそも引っかからない。**

## 通知

1. **ログ / DB** — `alerts/YYYY-MM-DD.jsonl` と `dupewatch_alert` テーブルに、
   判定に使った**生データ行ごと**保存。あとから `/co lookup u:<name> t:1h` で裏取りできる
2. **ゲーム内OP** — RCON で各サーバーに `dupealert <本文>` を送り、Skript が
   `dupewatch.notify` 権限を持つ人にだけ表示
3. **Discord** — 独立した webhook に POST（DiscordSRV とは無関係なので二重接続にならない）

同一プレイヤー×同一ルールは10分クールダウンでまとめる（`occurrences` を増やすだけ）。

## 構成

```
dupewatch.py            エントリポイント。cron から呼ばれる
lib/config.py           config.env の読み込み。CoreProtect の prefix と資格情報の解決
lib/db.py               docker exec 経由の MySQL アクセス + state の永続化
lib/notify.py           Alert と、4経路への振り分け（jsonl / DB / RCON / Discord）
lib/snbt.py             Base64 → SNBT の解析。持ち物から PDC を取り出す
rules/coreprotect.py    R1 / R2 / acquisition_events（R3 の照合API）
rules/economy.py        R4 / R5
rules/inventory.py      R3
schema.sql              dupewatch_alert / dupewatch_metrics
dupealert.sk            ゲーム内OP通知の受け口（Skript）
config.env.example      設定の雛形。実値は入れない
```

依存は**標準ライブラリのみ**。pip も仮想環境も要らない。Python 3.12 で動く。

## 導入

**★ 順番を守ること。いきなり通知を有効にしない。**

### 1. 本番ホストに置く

```bash
# 本番ホストの root で
mkdir -p /opt/dupewatch
# このリポジトリから dupewatch.py / lib / rules / schema.sql / dupealert.sk を転送
cp config.env.example /opt/dupewatch/config.env
chmod 600 /opt/dupewatch/config.env
chmod +x /opt/dupewatch/dupewatch.py
```

`config.env` は **`DUPEWATCH_SHADOW=1` のまま**にしておく。

### 2. テーブルを作る

```bash
docker exec -i minecraft-mysql mysql -u<user> -p minecraft < /opt/dupewatch/schema.sql
```

**既存のテーブルには一切触らない。** `CREATE TABLE IF NOT EXISTS` が2本だけ。

### 3. 通知を出さずに動作確認

```bash
/opt/dupewatch/dupewatch.py --dry-run -v
```

`--dry-run` は **SELECT を流して結果を表示するだけ**。DB 書き込みも通知もしない。
**本番に cron を仕掛ける前に必ずこれを通すこと。**

### 4. Skript を置く（ゲーム内OP通知を使うなら）

`dupealert.sk` を hub / main / sigen の `plugins/Skript/scripts/` に置いて `/sk reload`。
**サーバー再起動は不要。** そのあと `dupealert テスト` を1回送って OP に届くか確認する。

### 5. cron に入れる

```cron
*/5 * * * * /opt/dupewatch/dupewatch.py
17 4 * * *  /opt/dupewatch/dupewatch.py --purge
```

### 6. 1週間、記録だけ溜める

**ここを飛ばさない。**

```sql
SELECT rule, item_class, COUNT(*), MAX(delta)
FROM dupewatch_alert WHERE shadow=1 GROUP BY rule, item_class ORDER BY 3 DESC;
```

平常時に鳴っているものが誤検知。`config.env` の `THRESHOLD_*` で上げる。
落ち着いたら `DUPEWATCH_SHADOW=0` にする。

## 運用

```bash
# 直近のアラート
SELECT created_at, rule, severity, player_name, item_class, delta, summary
FROM dupewatch_alert ORDER BY id DESC LIMIT 30;

# 特定プレイヤーを追う
SELECT * FROM dupewatch_alert WHERE player_name='<name>' ORDER BY created_at;

# 証拠（判定に使った生データ）
SELECT evidence FROM dupewatch_alert WHERE id=<id>;
```

アラートが出たら、`created_at` の前後で CoreProtect を見る。

```
/co lookup u:<name> t:1h
```

## 知っておくべき前提と限界

### CoreProtect の table-prefix は3台で違う

2026-08-05 に分離した。同じ prefix を共有するとロックを奪い合って1台が起動できなくなり、
実際に main が11時間半ログを取っていなかった。

| サーバー | prefix |
|---|---|
| hub | `co_hub_` |
| main | `co_`（旧テーブルを引き継ぎ。`co_block` 515万行） |
| sigen | `co_sigen_` |

`cfg.co_table(server, "block")` を使うこと。**テーブル名を直書きしない。**
値は各サーバーの `config.yml` から実行時に読むので、変えてもコード修正は要らない。

### `co_material_map` の id は prefix ごとに完全に別物

`minecraft:diamond` は main=228 / hub=25 / sigen=101。**id を使い回すと別のアイテムを数える。**
prefix ごとに引き直すこと。この表は「ログに出た素材だけ」を遅延登録するので、
まだ存在しないマテリアルもある（解決できないものは黙って飛ばす作りにしてある）。

### action コード

実測で同定した。**9 と 10 は直感と逆なので注意。**

| | |
|---|---|
| container | `0`=取出 / `1`=格納 |
| item | `2`=drop / `3`=pickup / `6`=投擲 / `7`=矢 / `8`=道具破壊 / **`9`=クラフト材料の消費** / **`10`=クラフト成果物の生成** |

`9` を入手として数えると入手量を取り違えて誤検知になる。

### 時刻

`operations.log` は **JST**、ホストは **UTC**。9時間ずれる。**差分にしか使っていない。**

### 見えないもの（仕様）

- **設置済みチェストの中のカスタムアイテム。** `co_container.metadata` は Java シリアライズなので
  SQL から PDC を読めず、素体マテリアル単位でしか追えない。R3 が数えるのは
  **オンラインプレイヤーの持ち物（インベントリ + 防具 + エンダーチェスト + ポーチの中身）**だけ。
  監視アイテムをチェストに隠されると R3 からは見えない（R1/R2 が素体単位で部分的に補う）
- **取引が壊れた瞬間。** 実効解像度は約5分（MySqlPlayerBridge が90秒ごと + cron が5分ごと）。
  「このプレイヤーがこの5分で出所不明の X 個を得た」までしか言えない。
  どの取引呼び出しが壊れたかは特定できない。→ **段2のプラグインで補う予定**
- **監視対象外のバニラ dupe**（ピストン等）。「高価値アイテムだけ見る」という方針の裏面
- `s2_Minecraft` の残高テーブルと QuickShop のログ。`minecraft` DB ユーザーから権限が無い。
  `GRANT SELECT, TRIGGER ON s2_Minecraft.* TO '<ro_user>'`（R8 はトリガの有無も見るので TRIGGER が要る） を1回実行すれば精度が上がる

### 8/1 以前の CoreProtect ログ

MySQL に**入っていない**。CoreProtect に SQLite → MySQL の移行機能が無いため、
`use-mysql: true` にした時点で空から始まっている。

8/1 以前は各サーバーの `plugins/CoreProtect/database.db`（526MB）にしか無い。**消さないこと。**

## 落とし穴

### RCON の応答は4096バイトで分割される

`list` の結果を1パケットしか読まないと、**人数が多いとき14人ぶんしか見えない。**
実際に main で151人中84人しか処理できなかったことがある。

複数パケットを読むには、コマンドの直後に空のパケット（別 request_id）を送り、
その応答が返るまで読み続ける。

### 初回実行はベースラインだけ

state が無い状態では全員が「増えた」ことになるので、**比較せず現在値を保存して終わる。**
R3 は前回から30分以上あいた場合も取り直す（久しぶりのログインを誤検知しないため）。

### 秘匿情報

`config.env` と MySQL のパスワード、webhook URL を**このリポジトリに置かない。**
`Config.__repr__` はマスクしてある。ログにも出さない。

## 関連

| | |
|---|---|
| CoreProtect のロック競合 | `（内部ドキュメント）` |
| 構成の正 | `（内部ドキュメント）` |
| サーバー構成 | `（内部ドキュメント）` |
