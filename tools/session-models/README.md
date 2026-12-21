# OpenABの相談モデル選択

Node.js 22のstdio ACPアダプターです。MISAで会話を開始し、`/models` からAstra、Qwen、DeepSeekのいずれかを選んで質問します。初回の案内文を設定する場合は、同じ会話で `/models` を実行するよう案内してください。選択はスレッドまたはDMのOpenABセッション単位で、リセット後は選び直します。

## 導入

1. このディレクトリ一式を配置し、Node.js 22をOpenABとローカルワーカーの実行環境に用意する。
2. ローカルモデルを用意する。ワーカーに絶対パスの `OPENAB_SESSION_SOCKET` とCodex CLIの絶対パスを示す `OPENAB_CODEX` を設定し、別サービスとして `node /path/to/session-models/worker.mjs` を起動する。
3. 既設AstraサービスのUnixソケットを用意する。ソケットの親ディレクトリは管理下に置き、サービスとOpenABに必要なグループアクセスを付与する。ローカルワーカーのソケットは `0660`。既存パスがある場合はワーカーが起動を拒否するため、サービス停止と残留ソケットの所有元を確認する。
4. 対象のOpenABインスタンスに以下を設定する。Discordの利用者・チャンネルの許可はOpenAB側で設定する。

```toml
[agent]
command = "node"
args = ["/path/to/session-models/acp.mjs"]

[agent.env]
OPENAB_SESSION_SOCKET = "/run/example/consult-local.sock"
OPENAB_ASTRA_SOCKET = "/run/example/consult-astra.sock"
```

## ソケットと制約

| モデル | 接続先 | HTTP |
| --- | --- | --- |
| Qwen | `OPENAB_SESSION_SOCKET` | `POST /qwen` |
| DeepSeek | `OPENAB_SESSION_SOCKET` | `POST /deepseek` |
| Astra | `OPENAB_ASTRA_SOCKET` | `POST /advice` |

本文はUTF-8のプレーンテキスト、成功時はHTTP 200と回答のテキスト。質問は2,000文字まで、クライアントの応答待ちは180秒まで。ローカルワーカーはモデルごとに1件ずつ並行処理し、待機は合計最大2件、各25秒まで。処理枠や接続先に問題がある場合はエラーになり、他のモデルへの自動切替はありません。

相談はテキストのみで、添付は拒否します。新規セッションはモデル未選択です。モデル選択と直前1往復の文脈はACPのメモリに保持し、文脈は最長30分で失効します。選び直すと以前の文脈は破棄されます。Astraの選択中に入力した質問はクラウド相談サービスに渡ります。`/cancel` はACPの応答を打ち切り、後から届いた回答の表示を抑止します。下流の実行は終了まで続く場合があります。

確認は `node --test tools/session-models/*.test.mjs` を実行します。
