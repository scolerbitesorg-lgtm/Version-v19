# Bot-facing API (hub-v9)

Base: the site origin (any node; writes are proxied to the leader). All calls: `POST` (or `GET` where noted), JSON, header `x-bot-key: <PP_BOT_API_KEY>`.
`PP_BOT_API_KEY` is a server env var (16+ chars), set by ops. Without it every endpoint returns 404; a wrong key returns 403. Never put the key in chat.
Errors: HTTP 400 `{ok:false,error:"<code>"}`. Codes: `unknown_bot`, `bot_off`, `bad_chat`, `bad_request`, `hub_unavailable`, `already_connected:<hub>`, `not_connected`, `connection_off`, `no_admin_bot`.

## 0. Register bots first (admin panel "Bot tree", or op `bot.save`)
Kinds: `main` (one, top), `admin` (= teacher bot, under main), `helper` (under an admin), `worker`. Each bot has an `id` (a-z 0-9 _ -), optional default `hub`. Every call below carries `botId` = that registered id.

## 1. GET /api/bot/v2/hubs
Returns `{ok, hubs:[{slug,title}]}`: the visible hubs a chat can be connected to (includes `bwa`).

## 2. POST /api/bot/v2/chat-added
Call when a bot is added to a group/channel (Telegram `my_chat_member`).
Body: `{botId, chat:"-100123...", title, type:"supergroup|channel|group", by?: <telegram user id>}`
Reply:
- `{state:"connected", hub}`: chat is already connected (or the bot has a default hub: `auto:true`). Nothing to ask.
- `{state:"choose", hubs:[{slug,title}], text}`: show the user one button per hub, then call choose-hub with the tapped slug.

## 3. POST /api/bot/v2/choose-hub
Body: `{botId, chat, hub:"sw", name?: "course name", by?}`. Reply `{state:"connected", hub}`.
Effect: the chat is fixed to that hub. For non-bwa hubs a course is created inside the hub (named `name` or the chat title) and every video from this chat goes only there. A bot cannot move an existing connection: it gets `already_connected:<hub>`. Moving is an admin action (admin panel "Hub connections").

## 4. POST /api/bot/v2/ingest
Body: `{botId, chat, message:<Telegram message object>, storageMessageId?: <int>}`
- `message` is the Telegram message (needs `message_id`, `video` or `document`, optional `caption`).
- Chat must be connected and ON, else `not_connected` / `connection_off`: nothing is stored.
- IMPORTANT: the site copies the video into the storage channel with the MAIN bot (`copyMessage`), which only works if the main bot is a member of that chat. For chats where only your bot is a member, copy the message into the storage channel yourself first (your bot must be in the storage channel) and pass the new message id as `storageMessageId`. The site then skips its own copy.
- Reply `{queued:true, hub, bot}` or `{queued:false, reason:"no_media"}` (text, protected content). Same file twice is deduplicated.

## 5. Calls (helper -> its admin; main sees all)
- `POST /api/bot/v2/call` `{botId, chat?, text}` -> `{id, to}`. `to` = the bot's parent admin (falls back to main).
- `POST /api/bot/v2/calls` `{botId, status?: "open"|"done"}` -> `{calls:[{id,from,to,chat,text,at,status}]}`. A bot sees calls addressed to it; the main bot sees every call.
- `POST /api/bot/v2/call/done` `{botId, id}` closes a call (the addressed bot or main).
Telegram bots cannot read each other's messages, so helper -> admin requests must go through this API.

## Admin side (not for bots)
Admin panel: Hubs (home), per-hub settings, Hub connections (move/pause), Bot tree and calls. Ops via `POST /api/admin/v2/op`: `hub.save` (title, desc, logo, banner, accent, accent2, visible, ord), `bot.save`, `bot.del`, `conn.set`, `conn.move`.
