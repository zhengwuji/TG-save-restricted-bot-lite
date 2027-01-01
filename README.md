# TG-save-restricted-bot-lite

轻量单文件版 Telegram 受限内容保存 / 频道搬运机器人（无外部数据库依赖，支持多链接批量发送、话题群、相册合并、任务取消、按对话去重与自定义转存目标、服务器状态摘要）。

## 批量链接

支持在一条消息中同时发送多条链接或范围链接（换行或空格分隔，默认自动按每 10 个合并成一个宫格窗口并移除文案）：

```text
https://t.me/example_channel/1191
https://t.me/example_channel/1192
https://t.me/example_channel/1188-1197
```

## 快速配置

将 `config.example.json` 复制为 `config.json` 并填入自己的配置（切勿提交 `config.json`、`*.session`、`*.db`）：

```bash
cp config.example.json config.json
```

或使用环境变量：`ID`、`HASH`、`TOKEN`、`STRING`。

## 新增命令

- `/status` — 查看服务器运行状态摘要（脱敏）
- `/cancel` — 取消当前对话正在执行的批量任务
- `/merge on|off` — 开启/关闭批量自动合并窗口（默认 `on`，每窗最多 10 个且移除文案）
- `/settarget <频道ID|@用户名|off>` — 设置当前对话的自定义转存目标
- `/target` — 查看当前转存目标与去重开关
- `/dedup on|off` — 开启/关闭当前对话的链接去重（默认 `off`）
- `/myid` — 查看当前对话 Chat ID

---

# Save Restricted Bot

*A Telegram Bot, Which can send you restricted content by it's post link*

---

## Variables

- `HASH` Your API Hash from my.telegram.org
- `ID` Your API ID from my.telegram.org
- `TOKEN` Your bot token from @BotFather
- `STRING` Your session string, you can get it at [gist](https://gist.github.com/bipinkrish/0940b30ed66a5537ae1b5aaaee716897#file-main-py) and run it locally

---

# Usage

__FOR PUBLIC CHATS__

_just send post/s link_


__FOR PRIVATE CHATS__

_first send invite link of the chat (unnecessary if the account of string session already member of the chat)
then send post/s link_


__FOR BOT CHATS__

_send link with '/b/', bot's username and message id, you might want to install some unofficial client to get the id like below_

```
https://t.me/b/botusername/4321
```

__MULTI POSTS__

_send public/private posts link as explained above with formate "from - to" to send multiple messages like below_


```
https://t.me/xxxx/1001-1010

https://t.me/c/xxxx/101 - 120
```

_note that space in between doesn't matter_
