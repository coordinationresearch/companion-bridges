# companion-bridges

A small program that signs in to messaging services and passes their Chats and
messages to the Companion app. Companion starts it, writes one JSON request per
line to its stdin, and reads answers and events from its stdout. It talks to no
server of its own.

WhatsApp is the first Network. The program runs
[mautrix-whatsapp](https://github.com/mautrix/whatsapp)'s connector through
[mautrix-go](https://github.com/mautrix/go)'s `bridgev2`, with a stand-in for
the Matrix side and no homeserver. It is built to carry LinkedIn, Instagram
and X the same way later.

## Licence

AGPL-3.0, because the connectors it links are AGPL-3.0. The source is public so
that anyone who gets the program can get its source: `companion-bridges --source`
prints this repository's URL and the commit the binary was built from. Companion
runs it as a separate program and links none of its code.

## What this version does and does not do

- Signs in to WhatsApp by QR code, as a linked device named
  "Companion (the Mac's name)".
- Asks the phone for full history at sign-in, stores Chats and messages, and
  fetches older pages on request.
- Sends, reacts, sends files and marks read **only in the account's own
  "message yourself" Chat**. Every write passes one gate, `guardOwnChat` in
  `internal/core/service.go`, and no flag or setting opens it.
- Never sends the same request twice: each write carries a key, and
  `send.status` says whether a key never started, is done, is not done, or is
  unsure.

## Run

    companion-bridges serve --data <dir>     long-lived, JSON lines on stdin and stdout
    companion-bridges pair --data <dir>      sign in from a terminal by QR code
    companion-bridges --source               where the source is, and which commit

`<dir>` must sit outside any repository. Folders in it get mode 700 and files
mode 600, so only the Mac account that ran the program can read them:

    <dir>/events.db                          events sent, for replay
    <dir>/<network>/<account>/bridge.db      the connector's sign-in and state
    <dir>/<network>/<account>/messages.db    Chats, messages, write keys
    <dir>/<network>/<account>/files/         files fetched on request

stderr carries a few fixed lines and never a name, number, message text or ID.
`serve --debug-log <file>` writes the libraries' full logs to a mode 600 file;
that file does hold IDs, so keep it out of reports.

## Protocol

Each line is one JSON object.

    request   {"id": 1, "method": "hello", "params": {}}
    answer    {"id": 1, "ok": true, "result": {...}}
              {"id": 1, "ok": false, "code": "not_own_chat"}
    event     {"seq": 42, "event": "message.new", "network": "whatsapp",
               "account": "whatsapp:15555550100", "at": 1700000000000, "data": {...}}

`seq` only grows, across restarts too. `events.since` replays what a reader
missed, and answers `gap: true` when it asked for events older than the program
still holds.

Methods: `hello`, `accounts`, `login.start`, `login.submit`, `login.cancel`,
`logout`, `chats.list`, `chats.get`, `messages.page`, `messages.get`, `send`,
`send.status`, `react`, `markRead`, `file.get`, `events.since`, `shutdown`.

Events: `account.state`, `login.step`, `chat.changed`, `message.new`,
`message.changed`, `message.gone`, `sync.progress`.

IDs:

- account: `<network>:<account>`, such as `whatsapp:15555550100`
- Chat: `<network>##<account>##<the Network's own Chat ID>`, such as
  `whatsapp##15555550100##15555550123@s.whatsapp.net`
- message: the connector's own ID, opaque, and only unique inside its Chat

The error codes are the constants in `internal/protocol/protocol.go`.

## Build and test

    go build -o bin/companion-bridges .
    go vet ./...
    go test ./...

The tests run on a fake Network and never touch the internet.

`go.mod` pins the connector and mautrix-go to exact commits, and keeps one
`replace` for the HTTP library the connectors expect.
