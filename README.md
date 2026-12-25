# companion-bridges

A small program that signs in to messaging services and passes their Chats and
messages to the Companion app. Companion starts it, writes one JSON request per
line to its stdin, and reads answers and events from its stdout. It talks to no
server of its own.

WhatsApp is the first Network. The program runs
[mautrix-whatsapp](https://github.com/mautrix/whatsapp)'s connector through
[mautrix-go](https://github.com/mautrix/go)'s `bridgev2`, with a stand-in for
the Matrix side and no homeserver. LinkedIn
([mautrix-linkedin](https://github.com/mautrix/linkedin)), Instagram
([mautrix-meta](https://github.com/mautrix/meta)'s Instagram connector), X
([mautrix-twitter](https://github.com/mautrix/twitter)) and Slack
([mautrix-slack](https://github.com/mautrix/slack)) run the same way. For
each of the four the program has a full adapter. Once signed in, each
connector connects, and the Chats and history it brings in are stored in the
account's folder as WhatsApp's are. Instagram has the own Chat it defines
below. LinkedIn and X have none, and write in any Chat the Network has sent.
They also start one-to-one Chats with `chats.create`. Slack writes in any
Chat Slack has sent and starts no one-to-one Chat (see Slack below).
`chats.create` makes groups on LinkedIn, Instagram, X and Slack too.

Roam has no mautrix connector. The program carries its own,
`internal/roam/connector`, a `bridgev2` connector on the client protocol
Roam's desktop app speaks (`internal/roam`), run the same way (see Roam
below).

## Licence

AGPL-3.0, because the connectors it links are AGPL-3.0. The source is public so
that anyone who gets the program can get its source: `companion-bridges --source`
prints this repository's URL and the commit the binary was built from. Companion
runs it as a separate program and links none of its code.

mautrix-slack is AGPL-3.0, with the exceptions in its `LICENSE.exceptions`,
which name Beeper and Element and grant this program nothing. It links
`github.com/slack-go/slack`, which `go.mod` replaces with Beeper's fork
`github.com/beeper/slackgo` (BSD-2-Clause, `LICENSE` at its root).

The Roam connector is this repository's own code, under its AGPL-3.0. Its
socket is `github.com/coder/websocket` (ISC, `LICENSE.txt` at its root).

## What this version does and does not do

- Signs in to WhatsApp by QR code, as a linked device named
  "Companion (the Mac's name)".
- Names a WhatsApp person, and their one-to-one Chat, by the name the
  account's phone saved for them, else their business name, WhatsApp name or
  number, as Beeper does. The connector's own template skips the saved name.
- Signs in to LinkedIn, Instagram and X through a window Companion opens on
  the site's own sign-in page, and never by password. X then asks for its
  Chat passcode. After sign-in each one connects and its Chats and history
  are stored. LinkedIn and X also write in a Chat their `chats.create`
  gave.
- Signs in to Slack through the same window on slack.com's own sign-in page,
  which reads the session's `xoxc-` token and its `d` cookie. One sign-in is
  one workspace. It brings in every DM, group DM and channel the account is
  in, with history, paced under Slack's limits (decisions 44 and 18 of
  2026-11-26; see Slack below).
- On Instagram, an account's own Chat is the one-to-one Chat whose other
  member is another Instagram account signed in to this same program, such
  as the Owner's second account. It is nothing else: not a group, not a
  person who is not signed in here, and not the account's note-to-self. Its
  ID is the other account's number, the bare thread number. It becomes own
  once Instagram has sent the Chat, so a first message between the two
  accounts is made on the phone. Two Instagram accounts run at once, each in
  its own folder.
- Asks the phone for full history at sign-in, stores Chats and messages, and
  fetches older pages on request.
- On Instagram, fetches older Chats after the inbox's first page: at most 20
  pages, the first among them, one every 2 seconds, since Instagram can lock
  an account it reads as automated (the Owner's decision of 2026-11-23). The
  first page holds about 15 Chats and each later one 5, about 110 in all.
  Each new Chat is read when it arrives, at once rather than on that pace,
  and its history follows as any Chat's does. A login that hasn't finished
  resumes at its next connect, and a resumed run counts its pages from the
  start again, so the cap holds per run, not per login. The connector leaves
  this fetch off.
- On LinkedIn, reads and lists the account's 200 most recent Chats at
  sign-in, about 10 pages of 20, with no pause between pages (the Owner's
  decision of 2026-11-23). Each new Chat's last messages are read when it
  arrives, and its history follows as any Chat's does. Later syncs bring
  only Chats with activity since the last one that finished, so an older
  Chat arrives once it has new activity (see LinkedIn below).
- On WhatsApp, sends, replies, sends files, reacts, marks read, and edits and
  deletes the account's own messages in any Chat the account is in,
  one-to-one or group, and starts new ones
  (`contacts.check`, `chats.create`). This is the Owner's decision of
  2026-11-22.
- On LinkedIn, starts a one-to-one Chat by profile ID (`chats.create`) and
  sends, reacts, sends files, marks read, and edits and deletes the
  account's own messages in a Chat it gave. This is the Owner's decision of
  2026-11-24.
- On LinkedIn, Instagram, X and Slack, makes a group with `chats.create`. This
  is the Owner's decision of 2026-12-17, which widened decisions 39 and 43.
- On X, starts a one-to-one Chat by X user ID (`chats.create`), which sends
  nothing, and writes in a Chat it gave as LinkedIn does. This is the
  Owner's decision 43, as decision 39 was for LinkedIn.
- On Instagram, sends, replies, reacts, sends files, marks read, and edits
  and deletes the account's own messages in any Chat Instagram sent that
  isn't a message request, and starts no one-to-one Chat. This is the
  Owner's decision of 2026-11-26.
- On Slack, sends, replies, reacts, sends files, marks read, and edits and
  deletes the account's own messages in any Chat Slack sent, DMs, group DMs
  and channels, and starts no one-to-one Chat. This is the Owner's decision
  of 2026-11-30.
- Signs in to Roam through the window on Roam's own sign-in page. It brings
  in every DM, group DM, channel and meeting Chat, with history (decision 51
  of 2026-12-07; see Roam below). It sends, replies, reacts, sends files and
  marks read in any Chat Roam sent, and starts none; each of those passed a
  live check on the Owner's account on 2026-12-07. Edits and deletes are
  off.
- On LinkedIn and X, sends, replies, reacts, sends files and marks read in
  any Chat the Network sent that isn't a message request, and edits and
  deletes nothing there, apart from the Chats `chats.create` gave above.
  This is the Owner's decision of 2026-12-06.
- On LinkedIn and X, sends a text message or a reply the Owner pressed
  (`send`'s `pressed: true`) to a message request, which accepts it as a
  reply on the site does. One nobody pressed answers `message_request`.
  Files, reactions, edits and deletes stay off there, and Instagram requests
  stay shut. This is the Owner's decision of 2026-12-11 for LinkedIn, and
  decision 43 for X.
- Leaves a group or a channel through `chats.leave` on WhatsApp (groups and
  Channels), Instagram and LinkedIn (groups), Slack (channels) and X (groups
  and one-to-one Chats, the Owner's decision of 2026-12-10), and keeps the
  Chat's history (see "Leaving a Chat" below). It leaves no one-to-one Chat
  elsewhere, and nothing on Roam.
- Mutes, with no end, and unmutes any stored Chat the account hasn't left
  through `chats.mute`, on every Network. On WhatsApp, Instagram, LinkedIn and X the
  mute goes to the Network, so the phone's app shows it; on Slack and Roam,
  whose connectors have no mute, it is Companion's own (see "Muting a Chat"
  below).
- Pins and unpins any stored Chat the account hasn't left through
  `chats.tag`, on every Network, as the Network's own favourite: a pin on
  WhatsApp, Instagram and X, a star on LinkedIn and Slack, and Companion's
  own on Roam, whose connector has none (see "Pinning a Chat" below).
- Passes on when someone else starts or stops typing in a stored Chat, on
  every Network, as a `typing` live line that is never stored (decision of
  2026-12-07; see "Live lines" below). It sends no typing of its own.
- Every write passes one gate, `guardChat` in `internal/core/service.go`, and
  no flag or setting opens it. `guardChange` narrows it for edits and
  deletes, and `guardReaction` also lets through a reaction, or its removal,
  on a message the account sent itself on LinkedIn and X. `chats.leave`
  passes `guardLeave` in its place, `chats.mute` `guardMute`, and `chats.tag`
  `guardTag`.
- Never sends the same request twice: each write carries a key, and
  `send.status` says whether a key never started, is done, is not done, or is
  unsure. Keys are kept per Network and account in `writes.db`, which signing
  in again and signing out both leave in place.

## Run

    companion-bridges serve --data <dir> [--off a,b]   long-lived, JSON lines on stdin and stdout
    companion-bridges pair --data <dir>                sign in from a terminal by QR code
    companion-bridges --source                         where the source is, and which commit

`--off` names the Networks that are off, with commas between them (see
"Networks that are off" below). `pair` does not take it.

`<dir>` must sit outside any repository. Folders in it get mode 700 and files
mode 600, so only the Mac account that ran the program can read them:

    <dir>/lock                               held by the one process using <dir>
    <dir>/events.db                          events sent, for replay
    <dir>/writes.db                          write keys, by Network and account
    <dir>/crash.log                          what other code wrote to stderr
    <dir>/<network>/<account>/bridge.db      the connector's sign-in and state
    <dir>/<network>/<account>/messages.db    Chats and messages
    <dir>/<network>/<account>/files/         files fetched on request
    <dir>/<network>/<account>/kept           marks an account signed out with its history kept
    <dir>/<network>/<account>/kept.new       that mark while it is being written

One process uses a data folder at a time. `serve` and `pair` take an exclusive
lock on `<dir>/lock` before they open anything. A second process prints one
line to stderr, answers nothing, and exits with code 3.

Exit codes: 0 after stdin closes, a `shutdown` request or a signal; 1 when the
data folder does not open; 2 for bad arguments, and for a panic the program
could not stop; 3 when another process holds the data folder.

When stdin closes, or on SIGINT or SIGTERM, the program takes no more requests,
answers the ones still running, and then closes its stores. It waits at most
15 seconds for them, and the limit is the same after stdin closes, a `shutdown`
request and a signal. When the limit passes it prints one fixed line to stderr
and closes its stores with those requests still running.

Closing has a limit too, so the whole exit takes at most 30 seconds. Every
account stops at once, each bridge before its own store closes, and the
program waits at most 12 seconds for them and for a folder that is still
opening. When that limit passes, `events.db` and `writes.db` close, with 3
seconds to do it, the program prints
`companion-bridges: stopping with accounts still closing` to stderr and exits
with code 0. An account whose bridge had not stopped keeps its store open
until the process ends. No answered write is lost: each was written to its
file before its answer went out.

`writes.db` is written through to the drive on every commit (`fullfsync`), so a
power cut cannot lose the record that a send had started.

Every database the program opens, `events.db`, `writes.db` and each
`messages.db`, has SQLite's `secure_delete` on: a row that is removed, such as
a trimmed event, a deleted Chat or a write's stored answer, is zeroed in the
file and not left in a free page.

When an account signs in again, every folder it already has joins the new
sign-in, whether the account was signed in, signed out by the Network, or
signed out with its history kept: its Chats, messages and files are copied
into the new folder, and then the old folder goes, because it holds the old
linked device's keys. Signing out removes the keys and keeps the history (see
"Signing out" below). The program never removes stored history except
through `history.delete`. The account's write keys stay in `writes.db`,
without the answers they gave.

A stop in the middle of signing in again can leave the new sign-in's folder
beside the old one. At start the program settles every such folder before it
opens any account: the sign-in marked complete last becomes the account, and
the history of every older folder for that account joins it before the older
folder goes. A folder set aside, named `.aside-<account>-<time>`, is joined to
its account the same way; one with no account folder to join becomes that
account's kept history. Binaries before this one named such folders
`.old-<account>-<time>`; one with that name is renamed to `.aside-` first and
then joined the same way. When a join or a move fails, nothing is removed: the
new sign-in opens from its own folder, the old folder is not opened, and the
next start tries again. One folder and one account never open twice in one
process.

stderr carries a few fixed lines and never a name, number, message text or ID.
A panic the program stops prints one line with its type, not its value or stack.
A `network.read` that fails at a step with a name prints `code=<word>` and
nothing else on the line, where the word matches `[a-z][a-z0-9_]{0,39}`. X's
reads have such words ("Reading X's site").

A panic on a goroutine that a library started cannot be stopped, and Go prints
its value and stack, which can hold IDs. So once `serve` or `pair` holds the
data folder, it points file descriptor 2 at `<dir>/crash.log`, mode 600, and
writes its own fixed lines to a saved copy of the old descriptor. Anything
else that writes to stderr, the Go runtime and the libraries included, lands
in that file and not on the stream Companion reads. The file is emptied when
it is over 1 MB: at start, and every 30 seconds while the program runs. The
runtime and the libraries write to descriptor 2 directly, so the program
cannot stop a write at the limit, and the file can pass 1 MB by what is
written within those 30 seconds. A pipe that counted bytes would lose the
report of the crash the file is for. It can hold IDs, so keep it out of reports. Such a
panic ends the program with exit code 2 and nothing on stderr, and the report
is at the end of `crash.log`.

`serve --debug-log <file>` writes the libraries' full logs to a mode 600 file;
that file does hold IDs, so keep it out of reports.

## Protocol

Each line is one JSON object.

    request   {"id": 1, "method": "hello", "params": {}}
    answer    {"id": 1, "ok": true, "result": {...}}
              {"id": 1, "ok": false, "code": "not_own_chat"}
    event     {"seq": 42, "event": "message.new", "network": "whatsapp",
               "account": "whatsapp:15555550100", "at": 1700000000000, "data": {...}}
    live      {"live": "typing", "network": "whatsapp",
               "account": "whatsapp:15555550100", "at": 1700000000000, "data": {...}}

`hello` reports `protocol: 3`, and lists each Network with its sign-in flows:
`whatsapp` (`qr`, `phone`), `instagram` (`instagram`), `linkedin` (`cookies`),
`x` (`cookies`), `slack` (`token`) and `roam` (`roam`). `login.start` with a flow the list does not name gets
`bad_request`.

Each Network in `hello` also carries `writes`, which Chats its writes may
reach: `any_chat` for `whatsapp`, `existing_chats` for `instagram`, `slack`
and `roam` (any Chat the Network sent that is not a message request, with no
`chats.create` for a one-to-one Chat and no `contacts.check`), and `existing_and_created_chats` for
`linkedin` and `x` (the same, and `chats.create` for a one-to-one Chat). A caller reads each Chat's `writable` to know
whether a write may go there now.
A caller that doesn't know a value treats it as `own_chat_only`. A Chat `chats.list` and `chats.get`
give carries `created_chat: true` when writes reach it as one a
`chats.create` gave, and, on a Network whose writes say `any_chat`,
`existing_chats` or `existing_and_created_chats`, `writable`: whether a write may go there now, false for a
message request, `readable`: whether `markRead` may go there now, the
same as `writable` but true for a message request the Network sent, and
`sendable`: whether a `send` with text, no file and `pressed: true` may go
there now, the same as `writable` but true for a LinkedIn or X message
request, which the send accepts. A `send` without `pressed` reads
`writable`. A new Chat's `chat.changed` with the reason `created` already says
`writable: true` when it is. A caller that gets no `readable` or no
`sendable` reads `writable` in its place. When a Chat becomes a message
request or stops being one, as when the Owner accepts it on the Network's
own site or a LinkedIn or X send accepted it, `chat.changed` goes out with the
reason `request` and the row's new `writable`, `readable` and `sendable`.

Each Network in `hello` also carries `leave`: true when `chats.leave` can
leave some of its Chats (`whatsapp`, `instagram`, `linkedin`, `slack` and
`x`), false otherwise (`roam`). A Chat row's `can_leave` then says whether it
can leave that Chat now, so a caller tells a Network that leaves nothing from
a Chat it may not leave. A caller that sees no `leave` treats it as false.
It carries `custom_emoji` too: true when `react` takes a custom emoji's key
there (`slack` and `roam`), false otherwise.

Each Network in `hello` carries `groups` as well: what a new group needs
there, or null when `chats.create` makes none (`roam`).

    "groups": {"name": "required", "least": 2, "most": 20}

`name` is `required`, `optional`, or `none` when the Network's groups take no
name. `least` and `most` count the members besides the account.

| Network     | `name`     | `least` | `most` |
|-------------|------------|---------|--------|
| `whatsapp`  | `required` | 1       | 20     |
| `linkedin`  | `required` | 2       | 20     |
| `instagram` | `optional` | 2       | 20     |
| `x`         | `optional` | 2       | 20     |
| `slack`     | `none`     | 2       | 8      |

A caller that sees no `groups` asks for a group on WhatsApp alone.

`contacts.check`, `chats.create`, `chats.leave`, `chats.mute`, `chats.tag`, `network.read`, `networks.off` and `delete` came after protocol 3
first shipped and did not change it: they are new methods, and no answer to
an older method changed shape. A caller that pins 3 and never calls them sees
no difference but `untold` on an account signed out because its Network is off, the `writes`, `leave`, `custom_emoji` and `groups` values, the `methods` and
`features` lists, and Chats that leave `chats.list` after a `chats.leave`.

Methods: `hello`, `accounts`, `login.start`, `login.submit`, `login.cancel`,
`logout`, `history.delete`, `chats.list`, `chats.get`, `messages.page`, `messages.get`, `send`,
`send.status`, `react`, `unreact`, `edit`, `delete`, `markRead`, `contacts.check`, `network.read`, `chats.create`, `chats.leave`, `chats.mute`, `chats.tag`, `file.get`,
`events.since`, `networks.off`, `shutdown`. `hello` lists them in `methods`, so a caller can tell
whether this build answers `networks.off`, `contacts.check`, `network.read`, `chats.create`, `chats.leave`, `chats.mute`, `chats.tag` and `delete` before it asks.

`hello` also lists `features`, what this build answers beyond its methods:
`chats.list.left`, `chats.list`'s `left` parameter (see "Chats" below). A
build with no `features`, or without the name, ignores the parameter and
never lists a left Chat. `react.custom` is `react`'s custom emoji keys, and
`unreact.emoji` is `unreact`'s `emoji` (see "Writes" below). A build
without `unreact.emoji` ignores `emoji` and takes back any one of the
account's reactions on the message, so a caller sends it only to a build
that lists it. `send.pressed` is `send`'s `pressed`: a build without it
ignores the parameter and lets a text send nobody pressed into a message
request too.

Events: `accounts.ready`, `account.state`, `login.step`, `chat.changed`,
`message.new`, `message.changed`, `message.gone`, `sync.progress`,
`history.deleted`.

Live lines: `typing`. See "Live lines" below.

### Sign-in steps

`login.start` answers, and `login.step` events carry, a `step` with a `type`:

- `qr`: `qr` is the code's text, which Companion draws, and `expires_at` when
  it runs out. WhatsApp's.
- `code`: `code` is a code to type on the phone.
- `cookies`: Companion opens `cookies.url` in a window with a session of its
  own, sends `cookies.user_agent` when it is set, and lets the Owner sign in
  on the site's page. For each of `cookies.fields` it reads the value from
  any one of the field's `sources`: a `cookie` by `name` on `cookie_domain`, a
  `local_storage` key, a `request_header` or a `request_body` field on a
  request whose URL matches `request_url_regex`, or a `special` value the
  window works out itself, such as the user agent. `pattern` checks a value,
  and a `required` field must have one. `cookies.extract_js` is a script to
  run in the page; it gives a promise of an object keyed by field ID.
  `cookies.wait_for_url_pattern` is the URL the page must reach before the
  window closes by itself. `cookies.hidden` asks for the page and the script
  without showing the window, and `cookies.js_required` fails the sign-in
  when the script cannot run. Companion sends the values in `login.submit`
  as `fields`, keyed by field ID, and clears the window's session.
- `input`: `fields` are values to type, each with `id`, `name`, `type` (such
  as `2fa_code` for X's passcode) and, when set, `description`,
  `placeholder`, `pattern`, `min_length`, `max_length`, `optional`, `options`
  and `autofill_domain`. Companion sends them in `login.submit` as `fields`.
  The program checks none of them and the connector may not either, so
  Companion checks `pattern`, `min_length` and `max_length` itself before it
  sends. A connector's default value for a field is not passed on.
- `complete`: `account` is the account's ID.
- `failed`: the sign-in ended.

Every step carries `step_id` and `instructions` from the connector. What
`login.submit` carries, cookies, headers and the passcode alike, goes to the
connector and nowhere else: not to `events.db`, `crash.log`, stderr, an
answer or any file the program writes. A refused `login.submit` ends the
sign-in and answers one fixed code. The program reads it from the
connector's own error code, never from the connector's text:

- `cookies_rejected`: the Network refused the cookies or headers, or some
  were missing. Sign in again for a fresh set.
- `rate_limited`: too many tries for now, sign-ins or passcodes alike. Wait,
  then sign in again.
- `checkpoint`: the Network wants a check done on its own site or app first,
  such as Instagram's checkpoint or challenge, LinkedIn's block, or X's
  temporary lock.
- `account_suspended`: the Network says the account is suspended.
- `passcode_locked`: X Chat is locked after too many wrong passcodes. The
  Owner changes or resets the passcode in X, then signs in again.
- `login_failed`: any other refusal.

A wrong X passcode is not a refusal. The connector sends a new `input` step,
whose `instructions` say how many tries are left. Only the connector's own `bridge.db` keeps the sign-in it
makes from them, as for WhatsApp. `--debug-log` passes the connectors' own
logs through whole, and a connector may log what it was given.

### Events and replay

`seq` only grows, across restarts too. The program keeps the newest 20,000
events in `events.db` and trims older ones every 500 events, so it can hold up
to 20,499. `events.since` takes `seq` and `limit` and answers `events`,
`latest`, `more`, `gap` and `instance`, all read at one moment: every event up
to `latest` has already been written to stdout. `gap: true` means events after
`seq` have been trimmed or removed by `history.delete`, or `seq` is above
`latest`, so the reader must read state afresh.

`hello` and `events.since` carry `instance`, an ID made with `events.db`. It
stays the same across restarts and changes only when `events.db` is made new.
A reader that sees it change holds seqs from a lost journal, not a quiet one.

### Live lines

A live line says what is happening now. It has `live` in place of `event`,
and no `seq` and no `id`: it is never written to `events.db`, and
`events.since` never returns it, so a reader that missed one has missed it.
Live lines came after protocol 3 and did not change it. A reader that does not
know a live line ignores it as a line it does not understand.

`typing` says someone else is typing in a Chat, or has stopped:

    {"live": "typing", "network": "whatsapp", "account": "whatsapp:15555550100",
     "at": 1700000000000, "data": {"chat": "<chat id>", "sender": "<user id>",
                                   "typing": true, "timeoutMs": 15000}}

`chat` is the Chat's ID as `chats.list` gives it, and `sender` the person's
ID as `messages.page` gives a message's `sender`. `timeoutMs` is how long the
Network says the typing lasts without another line; a reader shows typing
until then. `typing: false`, with `timeoutMs` 0, comes when the Network says
the person stopped, and after their message arrives. Networks differ:
WhatsApp and Instagram send stops, and LinkedIn, X, Slack and Roam only let typing
lapse. Recording a voice message counts as typing.

The program drops the account's own typing from its other devices, typing in
a Chat it has not stored, and typing that comes while a sign-in's account is
not yet known. Networks repeat typing every few seconds; the program sends at
most one line a second for each sender in each Chat. A repeat inside that
second is dropped, and a change, such as a stop, waits for the second to pass
and is not lost.

### Accounts

`serve` opens account folders in the background, so `hello` answers at once.
`accounts` answers `ready: false` until every folder has been tried, and an
`accounts.ready` event follows the last one. Before that, an account missing
from the list may only not have opened yet.

An `account.state` event can come before `accounts` lists that account: the
account connects while its folder opens and is listed once the folder has
opened. A reader keeps such a state and does not drop it as unknown.

Every event the Network causes carries its account. A sign-in's account is not
known until the program has settled it, so what the Network sends between
completing the sign-in and that point (states, Chats, messages, progress) is
held and sent, in order, with the account once it is known. A sign-in the
program refuses or undoes sends none of it. A slot holds at most 10,000 such
events and drops any past that; a reader reads state afresh after a sign-in.

When a Network's own folder cannot be made or listed, none of its accounts can
be named. The program then sends one `account.state` event with that
`network`, an empty `account`, state `error` and code `folder_did_not_open`,
and opens the other Networks. `accounts` still turns `ready: true` and names
the Network in `failed_networks`, a list that is empty when every Network's
folder opened. The `accounts.ready` event carries `accounts`, `failed` and
`failed_networks`, each a count.

`account.state` and `accounts` carry a `state` and a `code`. The code is one of
this list and never a library's own text:

| state | code | what happens next |
|---|---|---|
| `connecting`, `connected`, `signed_out` | none | |
| `reconnecting` | `network_unreachable` | the Network's library reconnects by itself |
| `signed_out_by_network` | `signed_out_by_network` | nothing, until a new sign-in |
| `error` | `internal` | the program reconnects by itself about every 2 minutes until it connects |
| `error` | `stopped_by_network` | no retry: the Network refused in a way a retry cannot fix, such as another client taking the connection or a client that is out of date |
| `error` | `temporarily_banned` | no retry: the Network has banned the account for a time. The sign-in is still good, so do not ask for a new one. The account stays in this state until the program starts again after the ban ends |
| `error` | `folder_did_not_open` | no retry until the program starts again; the account answers `unknown_account` meanwhile, and a sign-in to it is refused |

A signed-in account's row in `accounts` also carries its own profile, as its
Network gave it at sign-in or since, each field absent when empty. These are
optional additions to protocol 3, and an older binary leaves them out:

- `name`, the account's display name. Before a Network names the account,
  the login's own remote name stands in.
- `username`, its handle without `@`: Instagram's and X's. WhatsApp and
  LinkedIn give none.
- `phone` and `email`, when the Network gives them: WhatsApp gives its
  number as `+` and digits.
- `avatar` names the account's own picture. It is opaque and changes when the
  picture does. `file.get` with `account` and `avatar`, and no `chat`,
  fetches it to a local file in the account's `files/` and answers `path`,
  `mime` and `size`, as a Chat's avatar does; an `avatar` the account no
  longer has answers `no_file`. The Network's own link never leaves the
  program.
- `team_name`, on Slack only, is the name of the workspace the account
  belongs to.

The profile is what the connector last saved on its login in `bridge.db`.

An account name comes from the Network. A sign-in fails, with the code
`login_failed` or a `login.step` of type `failed`, when the name is empty,
starts with `.`, or holds `#`, `/`, a backslash or a control character. One sign-in runs per Network at a time, and a second
`login.start` gets `login_running`.

A start whose join or move of a folder failed opens the account from its new
sign-in's folder and leaves the account's old folder unopened. A later
sign-in to that account joins the old folder then, as it joins any other, so
a failure at start does not refuse sign-ins until a later start succeeds.

A sign-in to an account that has a folder that is not open and that this
binary cannot join, such as one in state `folder_did_not_open` or one from a
newer layout, is refused: the
program signs out the new device, and the answer is `folder_did_not_open`,
or a `login.step` event of type `failed` carries `"code": "folder_did_not_open"`
beside `step`. The folder is never joined, moved or removed, so a newer
binary can still read it. Any other `login.step` of type `failed` that the
program decided carries a `code` the same way, such as `login_failed`, or
`unknown_network` when its Network was turned off.

### Signing out

`logout` takes `account`. It signs out at the Network and answers
`network_told`, false when the Network could not be told. The program waits at
most 30 seconds for the Network, and then signs the account out here with
`network_told: false`. It waits at most 15 seconds more for the connection to
close. A sign-out always keeps the history; deleting it is a second, separate
request, `history.delete`. `logout` still takes `keep_history`, which callers of
earlier versions sent, and ignores it: `false`, `true` and no value all keep
the history.

A `logout`, the join of a sign-in that completes, and a `history.delete` of
one account run one at a time, each to its end. A request that waits finds
the account again when its turn comes, and a `logout` acts on the account as
it was when asked: a second `logout` of an account that the first one signed
out answers `bad_request`, and so does a `logout` that waited for a sign-in to
the same account that replaced it, which leaves the device just paired signed
in. A `logout` that waited for a sign-in that was undone signs out the account
as it was.

The program removes everything in the folder that
could sign in or decrypt, which is everything but `messages.db` (with its WAL
files), `files/` and the program's marker files: the connector's `bridge.db`, which
holds WhatsApp's device keys and session store, goes whole, and so does any
other file a connector left there. It keeps the Chats, messages, members,
names and the files fetched before. The folder is marked with a file named
`kept` before anything is removed, so a stop part way is finished at the next
start, before the folder opens. Then:

- An `account.state` event carries state `signed_out`, no code and
  `history: true`.
- `accounts` lists the account with state `signed_out` and `history: true`,
  after a restart too. A signed-in account has no `history` field.
- `chats.list`, `chats.get`, `messages.page`, `messages.get` and `file.get`
  answer from the store. `own_chat` is false on every Chat and absent on the
  account. `messages.page` answers `start: false`, because what the Network
  said about a Chat's history went with the sign-in. `file.get` answers a
  file fetched before the sign-out and `not_signed_in` for any other.
- `send`, `react`, `markRead` and `messages.page` with `older: true` answer
  `not_signed_in` and reach nothing. A refused write leaves no key.
  `send.status` answers as before.
- `logout` for the account answers `bad_request`.

`kept` holds the account's name on its first line. A second line, `untold`,
says the program signed the account out because its Network was off, and the
Network was not told ("Networks that are off" below). A `logout` never writes
that line: its answer's `network_told` is the only record. The mark is written
as `kept.new`, synced and renamed, so a stop never leaves part of one. When
the rename fails, a mark that was there stays as it was.

Signing in again to an account that has a folder joins the two, whatever
state the account is in. The match is
the Network's own account name, the one a complete sign-in step reports and
the account's folder is named after: for WhatsApp, the account's phone number
as the connector's login ID. Only a sign-in whose name equals the old
account's exactly joins it, and a sign-in to any other account is listed
beside it and never reads it, so two accounts' history never mix. The join
runs once the sign-in is marked complete and before the old folder is
removed: the old folder's account closes, so its `messages.db` is open in
one place only, and the join reads it and never writes to it. At start, an
old folder that was not open is brought to this layout first, as opening it
would. Every Chat,
message, reaction, member and name the new store lacks
is copied in, a Chat or message the new sign-in already brought keeps its new
row, and files fetched before are linked into the new folder. The join's
commit is written through to the drive (`fullfsync`), as `writes.db`'s are,
before the old folder goes, so a power cut cannot keep the removal and lose
the join. The store's other commits are not. When the join
fails the sign-in is undone, its device signed out and `login_failed`
answered, and the old folder stays as it was and opens again. The new
sign-in's mark as complete goes before its device is signed out, so a stop
between the two never leaves a signed-out sign-in that the next start would
put in place of the one that works. A stop between the two is
finished at the next start, which joins the folders before it settles the
new one. After the join `accounts` lists the account once, signed in and
with no `history` field, and a reader reads `chats.list` afresh. bridgev2's
own record starts new with the sign-in, so an edit, removal or reaction the
Network sends later for a message from the kept history can be dropped when the
bridge does not know that message.

Write keys are kept by Network and account in `writes.db`, apart from every
folder, so keeping, joining and deleting history leave them alone. A key used
before the sign-out still answers `send.status` and never sends again after
the account signs in again; as after any sign-out, its stored answer was
removed.

`history.delete` takes `network` and `account`, the account's name as the
`account` field of an `accounts` row gives it, or its `id`. It removes a
signed-out account's kept history and every folder of that account: its own,
a folder set aside for it whose join failed, and a finished sign-in's folder
marked with it that never settled. What it removes never comes back. Each
folder is first renamed to `.gone-<random>`, a name that means only "remove",
so a stop part way leaves a folder the next start removes and never one that
opens or joins the account. It then sends a `history.deleted`
event with that `network` and `account` and empty data, and answers `{}`.
It first removes every event of that account from `events.db`, so
`events.since` never replays them, and then rebuilds the file (`VACUUM`) and
empties its log. That also drops the free pages that trims by binaries before
this one left holding text, so none of the account's text stays in the file.
A reader whose `seq` is below the newest event removed gets `gap: true` from
`events.since` and reads state afresh; a reader that had every event before
the delete gets `gap: false` and the `history.deleted` event. `seq` and
`instance` do not change. When the events cannot be removed the answer is
`internal` and nothing is removed.
`accounts` then no longer lists the account. Its write keys stay in
`writes.db`. For an account that is signed in, or that has no kept history,
it answers `bad_request`, and for an unknown Network `unknown_network`. It
also answers `bad_request`, and removes nothing, while a sign-in on the same
Network is running: that sign-in could be the same account and join the
history, and its account is not known until it completes. A caller cancels
or finishes the sign-in and asks again. While a delete runs, `login.start` on
that Network answers `login_running`.

### Networks that are off

Companion can turn a Network off. The accounts on it are signed out here and
kept as history, and nothing connects to it until it is back on. Companion
names the Networks that are off and writes nothing in the data folder. The
program holds the list in memory, so Companion names them again at each start.

`serve --off a,b` turns Networks off before any account folder opens.
`networks.off` replaces the list while the program runs:

    {"id": 7, "method": "networks.off", "params": {"networks": ["whatsapp"], "gen": 3}}

- `networks` is the whole list. An empty list turns every Network back on. A
  name this build does not carry is ignored.
- `gen` orders the lists, since requests run side by side. It is a whole
  number from 0. A list with a lower `gen` than the last one taken changes
  nothing and still answers `{}`. `--off` counts as `gen` 0.
- Without either one the answer is `bad_request`.

The answer is `{}`, and it comes before the sign-outs end.

What happens to an account on a Network that is off:

- **At start.** Its bridge does not open and nothing connects, so the Network
  is not told. The program marks the folder, removes the keys and opens the
  history. When the mark cannot be written the keys stay, the account is still
  listed as signed out, and the next start tries again. The answers kept for
  the account's write keys go, as they do in a `logout`: `send.status` still
  says a write is done, with no `result`.
- **While the program runs.** Once `networks.off` has answered, no new
  request reaches the Network. Every write, `contacts.check`, `network.read` and
  `messages.page` with `older: true` answer `not_signed_in`, and a refused
  write leaves no key. Stored history and files fetched before still answer.
  A request the program had accepted by then can still finish. The program asks
  the Network to end the sign-in and waits at most 30 seconds. Then it signs
  the account out here as `logout` does, whether or not the Network answered.
  A Network that comes back on does not stop a sign-out that has begun. An
  account whose folder is still opening is signed out once it has opened. A
  mark that cannot be written is handled as at start, and the account is
  listed as `untold` even when the Network was told.
- **Signing in.** `login.start` answers `unknown_network`. A sign-in that is
  waiting is cancelled, with a `login.step` of type `failed` and code
  `unknown_network`. One that the Network completes after it went off ends the
  same way: the program signs the new device out at the Network and keeps
  nothing of it. One the program was already settling is settled first, with
  its history joined, and then signed out.

Each account signed out this way sends an `account.state` event with state
`signed_out` and `history: true`. The event and the account's row in
`accounts` also carry `untold: true` when the Network was not told, and leave
it out otherwise. The Network may then still list this sign-in among its
linked devices or sessions, and the person can end it there. The row keeps
`untold` after a restart and after the Network is back on, until the account
signs in again or its history is deleted.

The connectors only log that a sign-out failed, so the program reads their
logs for it. It says `untold` when it cannot tell: when the account was not
signed in at that moment, or the connector logged any error during the call.
Roam has no call that ends a sign-in, so its accounts are always `untold`.
Slack is not asked to end a bot's token.

Turning a Network back on signs nobody in. The accounts stay as history until
the person signs in again.

Earlier versions of Companion wrote `kept` themselves, with `peer: network not
told` as the second line. The program settles such a mark at start:

| the Network | `bridge.db` | what happens |
|---|---|---|
| off | there or gone | the account is signed out as above, and the mark becomes `untold` |
| on | gone | a program had acted on the mark: the rest of the keys go, and the mark becomes `untold` |
| on | there | no program acted on it: the mark is removed and the account connects. If it cannot be removed, the account connects all the same |

### Paging

`chats.list` and `messages.page` take `limit` and an optional `cursor`. No
cursor starts at the newest. An answer with `more: true` carries `next`, which
goes back as the next request's `cursor`. A cursor is opaque. Chats page by
last message time and then ID, so Chats with no message yet page too.
`messages.page` returns message parts, and a message split over two pages
keeps every part. The `before`, `before_ts` and `before_id` parameters of
protocol 1 get `bad_request`.

`messages.page` also answers `start`. It is `true` when the page ends at the
Chat's first message: no stored part is older than the page, the Network has
said it holds no older history for the Chat, and everything it sent is stored.
An empty page never sets `start`, because history may still be on its way, and
the Network can take it back by sending more.

For WhatsApp the program reads two things. The history the phone sent at
sign-in marks each Chat with an end-of-history type, which the connector keeps,
and only "complete, no more messages remain on the phone" counts. bridgev2's
history task for the Chat must also be done, which means the connector has
handed over all it stored. The task alone is not enough: the connector also
ends it for a Chat the history never included, and when the phone still holds
more that it does not send.

So `start: false` does not promise older messages. It stays `false` for a Chat
the sign-in history left out, and for a Chat the phone first marked "more
remains" even after later requests fetch all of it, because the connector
does not keep the type that comes with those later answers.

### Chats

These fields are all optional additions to protocol 2.

- `member_count`, on `chats.list` and `chats.get`, counts the Chat's stored
  members.
- `member_names`, on both, is up to 4 display names of members other than the
  account, so a group row reads without `chats.get`. The account itself is
  left out, and so is a member the Network gave no name: a name is never made
  from an ID. Members come in the order `members` lists them, by ID. Absent
  when no other member has a name.
- `avatar`, on both, names the Chat's picture when the Network gave one. It
  is opaque and changes when the picture does. `file.get` with `chat` and
  `avatar` fetches it from the Network to a local file and answers `path`,
  `mime` (read from the file's first bytes) and `size`; an `avatar` the Chat
  no longer has answers `no_file`. The Network's own link never leaves the
  program. For WhatsApp a one-to-one Chat's picture is the other person's.
  A new picture sends `chat.changed` with the reason `avatar`.
- `read_up_to`, on both, is the newest message the account has read in the
  Chat, as `{"id": ..., "ts": ...}`: the message's ID and its time. It moves
  when the account reads on another of its devices, which bridgev2 reports
  as the Owner's own read receipt, and on `markRead`. It never moves back to
  an older message. Absent until a read is known.
- `members`, on `chats.get` only, lists them. Each has `id` (the Network's user
  ID), `name` when the Network gave one, `is_self`, `handle`, and `avatar`
  when the Network gave the member a picture. `avatar` is opaque and changes
  when the picture does; `file.get` with `chat`, `member` (the member's `id`)
  and `avatar` fetches it as a Chat's avatar is fetched, and answers `no_file`
  for a replaced picture or a user who is neither a member nor the sender of
  a stored message in the Chat. The account is
  one member, whichever of its IDs the Network used. A member change sends
  `chat.changed` with the reason `members`. Changes that arrive within 300 ms
  of each other in one Chat make one event.
- `last`, on both, is the newest stored message: `id`, `part`, `ts`, `sender`,
  `sender_name`, `sender_handle`, `from_me`, `kind` and `text`. A removed
  message keeps its `kind`, has no text, and has `gone: true`. A Chat with no
  stored message has no `last`. It is read when the answer is made, so it is
  right after an edit, a removal and a run of history.
- `name_source` says where `name` came from. `network`: the Network named the
  Chat. `member`: a one-to-one Chat with no name of its own, named after its
  other member's display name. `none`: nothing names the Chat, and `name` is
  empty. The program never makes a name from an ID.
- `channel: true`, on Slack and Roam only, marks a public or private channel,
  and on Roam a meeting Chat too. A
  channel's `kind` is `group`. A group DM is `kind: "group"` without it, and
  a DM is `kind: "dm"`. A channel that becomes a group DM, or back, sends
  `chat.changed` with the reason `kind`.
- A Chat that becomes a message request, or stops being one, sends
  `chat.changed` with the reason `request`, on every Network that marks
  requests. The program keeps each room's last flag from bridgev2's bridge
  info, read from bridgev2's own record when the Session opens, so a change
  that comes while it was off is told too. A sync that only renames a Chat
  sends none.
- `can_leave: true`, on both, marks a Chat `chats.leave` may leave now: a
  group or a channel of a kind its Network leaves, or on X a one-to-one
  Chat, that is not a message request. Absent when false, and on every
  other Network's one-to-one Chats.
- `left: true`, on `chats.get`, marks a Chat the account left through
  `chats.leave`. `chats.list` leaves such a Chat out, unless the request
  says `left: true`: then it lists the Chats the account left too, in their
  place by last message time, each with `left: true` and no `can_leave`.
  Every other row, and the default answer, are as without it. A Chat whose
  leave was `unsure` is not left and lists as any other. A cursor from a
  list with `left: true` answers `bad_request` in one without it, and the
  other way round, since the two lists page over different Chats.
- `unread_mentions`, on Slack and Roam only and on every Chat there, counts the Chat's
  unread messages that mention the account (`mentions_me` below), 0 when
  none does.

Members are stored only for a Chat the program holds. A member change, a
new Chat name or a new picture the Network reports for a Chat that was deleted, or never made,
is dropped: it makes no Chat and sends no event. Deleting a Chat deletes its
members.

A folder made before members were stored gets each one-to-one Chat's two
members the next time it opens. A group gets its members when the Network next
reports the group.

`archived` and `marked_unread` are not answered. The WhatsApp connector reports
an archived Chat only as a room tag, and only when its `archive_tag` setting
and bridgev2's `only_bridge_tags` setting are both set, which this program
leaves off. It reports "marked unread" only inside history at sign-in, where it
decides whether the run counts as read.

### Handles

Every sender and member has a Handle: `sender_handle` on a message and on
`last`, `handle` on a member and on each of a message's `reactions`. A Handle
is `{"kind": "phone", "value": "+15555550123"}` when the Network's ID is a
phone number, and `{"kind": "network_id", "value": ...}` otherwise. Each
Network has its own rule, behind its adapter. WhatsApp's rule follows the
connector's user IDs: only an ID on the phone-number server that is 7 to 15
digits is a phone number. A hidden ID (LID) and a bot are always `network_id`,
so a hidden ID never shows as a number. A message with no sender has no Handle.

### Messages

These fields are optional additions to protocol 3, on `messages.page`,
`messages.get`, `message.new` and `message.changed`.

- `html` is the message's formatted text as the Network's connector rendered
  it, beside `text`, which stays the plain form. It is there when the
  connector gave formatting: headings, bold, links, lists and tables, as
  Beeper's own API gives it. A file's caption has one when its caption is
  formatted. A location, a file with no caption, a removed message and a
  message with no formatting have none. An edit sets it again from the
  edit's content, and an `edit` sent through the program clears it, since
  its text is plain.
- `sender_avatar` names the sender's picture, as a member's `avatar` does,
  and `file.get` with `chat`, `member` (the sender's ID) and `avatar`
  fetches it. A sender need not be among the Chat's `members`: Slack's
  connector stores only the first 5 members of a channel, and a bot posts
  in a channel without being one of them.
- `name` and `image` on a reaction mark a custom emoji. `name` is its
  shortcode with no colons, such as `invented-party`, and `image` names its
  picture, opaque, starting with `e`, and changing when the picture does.
  `file.get` with `chat`, `emoji` (the reaction's `emoji`, exactly as given)
  and `image` fetches the picture into the account's `files` folder and
  answers `path`, `mime` read from its first bytes, and `size`. It answers
  `no_file` when no reaction stored in the Chat has that `emoji`, or the
  emoji's picture no longer has that `image`, and `bad_request` when
  `image` comes without `emoji`, or either without `chat`. With `chat` and
  `emoji` and no `image`, it fetches the picture the emoji has in the Chat
  now and answers its `image` too, when a reaction stored in the Chat has
  that `emoji` or the Network knows it there as `react` would take it, so a
  caller can draw a custom emoji no reaction in the Chat has used yet; any
  other key answers `no_file`. A reaction
  whose emoji is a character has neither field, and nor does a custom emoji
  whose picture the program doesn't know. A custom emoji's `emoji` is a key
  for display, `file.get`, `react` and `unreact`: on Slack the picture's
  `mxc://companion.local/...` URI, on Roam its code, such as `:invented:`.
  A signed-out Slack account that kept its history still
  gives `name` and `image`, and `file.get` serves only a picture fetched
  before the sign-out, answering `not_signed_in` for any other. A Roam
  account Roam signed out serves only fetched pictures too.

On Slack a custom emoji's picture comes from `emoji.slack-edge.com` over
https with no token or cookie: the connector answers its fetch with a link,
which the program follows only to that host, refusing a redirect to any
other, and only up to 4 MB. Every other link Slack's connector gives, such as
a file shared from another service, stays refused. A workspace's emoji
reads its name from the key alone, signed in or not; an alias reads as the
emoji it names.

On Slack an emoji shortcode such as `:bell:` in `text` and `html` is the emoji
itself, as Slack's app shows it, header blocks included, which the connector
leaves as shortcodes. A workspace's own emoji stays a shortcode. Shortcodes in
code and in HTML attributes stay as they are.

A reaction belongs to one part of a split message. When the Network names the
part, the reaction shows on that part only. When it names none, or names a part
the store does not hold, the reaction shows on the first part only.

An edit the Network reports can take a part away, such as a file's caption,
which then reads as removed (`message.gone`). A later edit that adds the part
again brings it back with its new text and sends `message.changed`. A part of
a message removed whole stays removed.

A message's `kind` is `text`, `image`, `video`, `audio`, `voice`, `file`,
`location`, `notice`, `emote`, `sticker`, `poll` or `unsupported`. A `poll` is
the start of a poll, and its text is the connector's rendering of the question
and the options. A vote in a poll is not a message: it makes no row, no event
and no unread count. `unsupported` is a message the program cannot read. It has
a sender and a time and no text, so the Chat shows that something arrived.

On Slack a message from someone else carries `mentions_me: true` when it tags
the account's user, a user group the account is in, or `@here`, `@channel` or
`@everyone`. It is set when the message is stored and kept on every part of
it, and an edit that adds or removes a mention sets or clears it. On Roam it
works the same way for a mention of the account's address, `@all`, or the
channel's own group, a mention in a file's caption included. On every other
Network it is absent.

### Writes

`send`, `react`, `unreact`, `edit`, `delete` and `markRead` take `chat` and `key`. `send.status`
takes `account` and `key`, and answers for an account that has signed out
too.

A message split into parts is one message with several `part` values, the
same strings `messages.page` gives (`""` for a message with one part). A
write names a part as such a string, not as a number.

- `react` takes `message`, `emoji` and an optional `part`, and reacts to that
  part at the Network. With no `part` it reacts to the message's first part.
  A part that is not stored answers `not_done` and reaches nothing. `emoji`
  is one emoji and nothing else, at most 40 bytes: one emoji with its skin
  tone, a flag, a keycap, or emoji joined by ZWJ. Or it is a custom emoji's
  key, a content URI of the shape `mxc://<server>/<id>` (server at most 64
  letters, digits, dots and dashes; id at most 304 letters, digits, `_` and
  `-`, which fits the longest Slack emoji media ID hex-encoded), or a
  custom emoji's name, `:name:` (1 to 32 lower-case letters, digits, `_`,
  `+` and `-`, Roam's own rule for a name). Anything else, a letter, a word or two emoji among them, answers
  `bad_request` before the gate and the key, on every Network, because X
  sends the string end to end. `deliver` checks the reaction's key again on
  LinkedIn and X, and lets no custom key through there.
- A custom emoji's key passes the gate as any reaction does. Then, before
  the key is used, a Network that takes no custom emoji (every one but
  Slack and Roam, `hello`'s `custom_emoji`) answers `unsupported`. On Slack
  a name, a key of another workspace, or one the connector doesn't know
  answers `bad_request`; on Roam a link, or a name whose picture the
  connector doesn't know in the Chat, does (see "Roam" below). The connector knows a
  key when its record of the workspace's emoji (its `emoji` table in
  `bridge.db`) holds it as a picture of this sign-in's workspace; it sends
  such a reaction as the emoji's shortcode. A key of another workspace, an
  emoji the connector never saw, and one the workspace removed are not
  known. The reaction is stored under the key, as one that came from Slack
  is.
- On WhatsApp the gate lets a write through to any Chat the store holds,
  which only the Network can have sent: a one-to-one Chat or a group. A Chat
  the store does not hold answers `not_own_chat`, so `chats.create` comes
  first for someone new. `deliver` in `internal/bridge/session.go` checks
  the same again. Every other rule holds there as everywhere: one emoji per
  reaction, no write to a message request, `edit` and `delete` only on the
  account's own message, and a key on every write.
- No write but `markRead`, and on LinkedIn and X a `send` with text and no
  file, goes to a Chat the Network holds as a message request, since a message or
  a reaction there accepts the request. Such a Chat is not own, a message in
  it is not the account's for `react` and `unreact`, which answer
  `not_own_chat`, and `deliver` refuses any event for it but a read receipt
  and that text message. LinkedIn, Instagram and X all mark message
  requests.
- A LinkedIn `send` with text and `pressed`, with or without `reply_to`, reaches a
  message request (`guardSend`, `CanSendToRequest`) and accepts it, the
  Owner's decision of 2026-12-11. It needs all of these: bridgev2 holds the
  Chat's portal under exactly the stored key with a room, flags it as a
  request, and the connector says it accepts a request with the message
  itself (`AcceptWithMessage` fully supported). bridgev2 then calls no
  separate accept, and the connector sends the message with the
  conversation's state set to accepted. A portal the program can't read, or
  a connector that stops saying so, keeps the send refused. The program
  does not clear the flag itself: the connector does when the message comes
  back from LinkedIn, or at the next sync, and `chat.changed` with the
  reason `request` says so. Until then the row reads `writable: false,
  sendable: true`, a second send goes the same way, and reactions wait. It
  uses the same key as every write, and one key sends once.
- A `send` into a LinkedIn or X message request needs `pressed: true`:
  the Owner pressed it himself, as Companion says only for his own press
  (never for Auto, an Ask or the Terminal). One without it, or with
  `pressed: false`, answers `message_request` where a pressed one would go
  (`guardUnpressedSend`), stores no key and reaches nothing, and
  `not_own_chat` where none would. In a Chat that is no request, `pressed`
  changes nothing. The gate reads the request state bridgev2 holds for the
  portal at that moment, as `writable` does, and `deliver`'s own gate
  (`allows`) lets a text into a request only when the send carries the
  press, so a Chat that became a request since answers `not_done` with
  nothing sent.
- An X `send` with text, with or without `reply_to`, reaches a message
  request and accepts it too, the Owner's decision 43. X's connector
  accepts by a separate call (its capabilities say `AcceptWithButton` only),
  which bridgev2 would make before the message and then send the message
  even when the accept failed. So the program makes the accept itself
  first, through bridgev2's own accept event in the Chat's turn, and sends
  the text only once the accept went through and the Chat is no longer a
  request. A failed accept answers `not_done` and the Chat stays a request.
  It needs bridgev2 to hold the Chat's portal under exactly the stored key
  with a room, flagged as a request, and the connector to take an accept
  and say `AcceptWithButton` fully supported. bridgev2 clears the flag on
  the accept, so `chat.changed` with the reason `request` follows, the row
  reads `writable: true`, and later writes go as in any Chat. An accept that
  went through stays, even if the text then fails. Instagram's connector
  accepts by a separate call too, but its requests stay shut to `send`.
- `markRead` reaches a message request the Network sent (`guardRead`,
  `CanRead`), so opening a request marks it read on the Network as it does
  any other Chat. It never accepts the request: the program hands the
  connector the receipt itself, bridgev2 accepts a request only before a
  message or a reaction (`autoAcceptMessageRequest`), and the read receipt
  handlers of LinkedIn, Instagram, X, WhatsApp and Slack (checked against
  the versions in `go.mod` on 2026-12-10) mark the conversation read and
  accept nothing. Reactions, edits, deletes and leaves stay refused there,
  and so do sends and replies but LinkedIn's and X's text above.
- `send` takes an optional `reply_to` and `reply_to_part`, with the same rule.
  A reply goes out only when bridgev2 holds its target in the same Chat;
  otherwise, as for a message kept history brought back that this sign-in's
  bridge never saw, it answers `not_done`, since bridgev2 would send it as a
  plain message. The check waits its turn behind what the Network is
  delivering in the Chat, so a reply to a message Companion has just heard
  of finds it. On Slack a reply goes under its thread's first message, and
  the stored message and `result.message` name that message as `reply_to`.
  When the Network deletes the target after the check and before the send,
  the message goes out as a plain one, into the channel on Slack, and it is
  stored and answered with no `reply_to`.
- `unreact` takes `message`, an optional `part`, an optional `emoji` and an
  optional `account`, which must be the Chat's account or the answer is
  `bad_request`. It takes back the account's own reaction on the message:
  bridgev2 finds it in its record of reactions, the one on that part first,
  and the program hands it a removal. With `emoji`, a Unicode emoji or a
  custom emoji's key as `react` takes them, it takes back only the
  account's reaction with that emoji, matched as bridgev2 keeps it (on
  Slack by shortcode, or by the name a custom key holds), with or without
  a variation selector. Without `emoji`, or with `null`, it takes back any
  one of them, as before. `emoji` of any other shape, `""` among them,
  answers `bad_request` before the gate. A custom key on a Network with no
  custom emoji answers `unsupported`, and one of another workspace
  `bad_request`, both before the key is used. A custom key need not be one
  the connector still knows, since the workspace may have removed the emoji
  since. It answers like
  `react`, and `not_done` when the account has no reaction there, or none
  with that emoji, that the bridge knows of. A reaction replaces the account's
  last one on the message on every Network but Slack, which keeps each
  emoji the account adds; there `unreact` takes back one of them, and only
  that one leaves the stored message, a reaction stored by an older binary
  among them.
- `edit` takes `message`, `text` and an optional `part`, and replaces the
  text of one of the account's own messages at the Network. `delete` takes
  `message` and an optional `part`, and removes one of the account's own
  messages for everyone at the Network. An edit goes through bridgev2, which
  hands the connector an edit as it would one from a Matrix client. A delete
  goes to the connector as bridgev2's removal would, in the Chat's turn of
  bridgev2's queue, through the sign-in bridgev2 counts in the Chat.
  With no `part` they name the message's first part. A request with no
  `message`, or an `edit` with empty text, answers `bad_request` first. Then
  come the own-Chat gate and the signed-out check, a missing key, and
  `unsupported` on a Network whose connector takes no edits or no deletes.
  Then a message or part the store does not hold, a message the account did
  not send, and an `edit` of a part that is not text answer `bad_request`.
  None of these uses the key.
- Each Chat's own rules come next, as the connector gives them for the
  Chat, and bridgev2's record of the message must say the account sent it.
  A Chat that takes no edits or no removal for everyone, a message past the
  Network's time for either (an edit within 15 minutes on WhatsApp and
  Instagram, and at most 5 edits on Instagram; an edit or a delete within an
  hour on LinkedIn; a delete within 2 days on WhatsApp; whatever the
  workspace sets on Slack), a message already removed, and one the bridge
  has no record of answer `not_done` and reach nothing. The check waits its
  turn behind what the Network is delivering in the Chat, so the account's
  own message from another device, which Companion has just heard of, is
  found. A delete checks in the same turn that hands the Network the
  removal, since bridgev2 checks no rules for one: a delete held back past
  the Network's time answers `not_done`.
- A `done` edit stores the new text and the time of the edit, and sends
  `message.changed`. A `done` delete marks every stored part of the message
  removed and drops its text and file, since the Network removes the whole
  message, and sends `message.gone` for each part, as a removal the Network
  reports does. bridgev2's record of every part goes too, so a reply to
  another part answers `not_done`. An edit done at the Network while a
  delete removed the message leaves it removed and sends no
  `message.changed`. The same key again answers as the first time and
  reaches nothing.
- `markRead` takes an optional `up_to`, a message ID in the Chat, and marks
  the Chat read through that message and no further: messages from others
  after it stay unread, and `read_up_to` names it. An `up_to` the Chat does
  not hold answers `bad_request` before the key is used; the own-Chat gate
  and the signed-out check come first, so another Chat answers
  `not_own_chat` whatever it holds. A mark through a message older than
  `read_up_to` leaves `read_up_to` where it is, and the unread count counts
  from it. An `up_to` bridgev2 holds no record of in the Chat, such as a
  message kept history brought back, answers `not_done`, since the Network
  would otherwise mark through now. With no `up_to` it marks through the
  newest message, as before. When the Network refuses the mark, the answer
  is `not_done` or `unsure` and the Chat's `unread` stays. A mark waits its
  turn behind what the Network is delivering in the Chat, so an `up_to`
  Companion has just heard of is found, and two marks in one Chat reach
  the Network one at a time. It goes only through the sign-in bridgev2
  counts in the Chat; in a Chat it does not count this sign-in in, such
  as one an earlier sign-in shared, the mark answers `not_done`.

X has no own Chat: the Owner chose to treat none as own, though the connector
knows a Chat of the account with itself. `send`, `react`, `unreact` and
`markRead` reach any Chat X has sent that is not a message request, and
`markRead` a message request too. `edit` and
`delete` answer `not_own_chat` and store no key. The connector would edit
or delete for everyone only in a Chat that has its encryption keys, and
elsewhere would delete for the account alone. X's Chat ID is the
connector's portal ID: a one-to-one Chat's two user IDs joined by `-` in
the order X gives them, such as
`x##5550000001##5550000001-5550000002`, and a group's ID with its leading `g`,
such as `x##5550000001##g5550000099`. Companion's `chat-match.ts` sorts the
first and drops the `g` itself. `start` on `messages.page` is never true on X:
the connector says "no more" also when a page held nothing it could read.

A `send` that is `done` answers `result.message`. When the Network took the
message and the program could not write its row to `messages.db`, the answer
is still `done`, because the send happened, and `result.stored` is `false`.
The field is absent when the row was written. A caller that sees
`stored: false` keeps `result.message` as its only copy: `messages.page` will
not show that send, and the message must not be sent again under a new key.

### Reading LinkedIn's site

LinkedIn and X answer this (X's below). Instagram and WhatsApp answer
`unsupported`.

`network.read` makes one GET on LinkedIn's own site with the account's own
session: the cookie jar the connector's client holds, so a cookie LinkedIn
sets reaches both, and the browser headers the account signed in with.
LinkedIn sees the one client the account signed in with. Companion reads New
chat's people search and link lookup, a Person's mutual connections and the
birthdays page this way, not through a window with a sign-in of its own
(Companion's ADR 0713). The program parses nothing and keeps nothing it read.

    request   {"method": "network.read", "params": {"account": "linkedin:ACoAAFixture",
               "path": "/voyager/api/identity/dash/profiles?q=memberIdentity&memberIdentity=fixture-person"}}
    answer    {"status": 200, "type": "application/vnd.linkedin.normalized+json+2.1", "body": "{...}"}

- `path` is one of four, each a read that changes nothing
  (`linkedinReads` in `internal/bridge/linkedin_read.go`): a profile by its
  `/in/` name; the people search's GraphQL query
  (`voyagerSearchDashClusters.<hash>`, whose hash LinkedIn changes with its
  deploys); the people search page, where that hash is found again; and the
  birthdays page, which has no API. Any other path, or one with a space,
  control character, backslash, fragment or non-ASCII byte, or past 4,096
  bytes, answers `bad_request` before anything goes out.
- `path` names its read once: a query that gives `q`, `memberIdentity` or
  `queryId` twice, an escape or a dot segment in the path is refused.
- Nothing goes out without the account's `li_at` and `JSESSIONID`.
- A redirect is never followed. One to a security check answers
  `checkpoint`, one to a sign-in page, LinkedIn's wall, its front page or
  another site `not_signed_in`. A 403 or LinkedIn's 999 answers `checkpoint`,
  as the connector reads them at sign-in. A deleted `li_at` or a 401 answers
  `cookies_rejected`, a 429 `rate_limited`. Any other answer, another
  redirect or a 404 included, comes back as itself.
- A cookie LinkedIn sets reaches the connector's jar host-only, as the jar
  is saved, so it replaces the one of that name. A read that changed
  `li_at` or `JSESSIONID` saves the login, so a restart keeps them. A
  cookie answered after the connector cleared the jar is dropped.
- A body past 4 MiB answers `too_large`. A read gives up after 30 seconds.
  A failure on the way answers `network_error`.

### Reading X's site

`network.read` on an X account makes one GET on X's API as the account: its
cookies, the bearer, `x-csrf-token` from `ct0`, X's own headers, a client
transaction ID signed with the session the connector cached, the browser
headers it signed in with, and the connector's Chrome TLS stack. Companion
reads New chat's people search and username lookup and a Person's
followers you know this way (Companion's ADR 0713, OS-4).

- `path` is one of four (`xReads` in `internal/bridge/x_read.go`): the
  typeahead the connector's own search uses
  (`/i/api/1.1/search/typeahead.json`, with `q` of 1 to 100 bytes,
  `result_type=users` and nothing else but `src`), and the GraphQL
  operations `UserByScreenName`, `FollowersYouKnow` and `Following`, named without a
  query ID (`/i/api/graphql/UserByScreenName?variables={...}`), with
  `variables` and nothing else. Any other path answers `bad_request`
  before anything goes out.
- X changes its GraphQL query IDs as it ships its web client, so the
  program finds them: it reads X's signed-in page `/home` as the account,
  the client's main script it names on `abs.twimg.com` (without X's
  cookies), and up to six of the client's user-page chunks for an
  operation the main script lacks. Each operation's ID comes with the
  feature switches it lists, sent with the values the page gives them,
  false where it gives none. What it found is kept for each account for a
  day, since the values are that account's, or until X answers a GraphQL
  read 404 or 400. A script that names no ID for the
  operation fails the read (`network_error`), and X's API hears nothing.
- A lookup that failed on what X answered (no main script, no query ID,
  another status, a page past its limit) is kept for that account for 30
  minutes, or until it signs in again. Until then its GraphQL reads that
  need the lookup print the same `code=` line and send nothing. A broken
  connection or a refusal is not kept, and neither is an operation no script
  names when any chunk timed out, broke off or answered 5xx.
- Nothing goes out without the account's `auth_token` and `ct0`.
- The connector keeps its live cookies in its own client and saves only
  the ones the account signed in with, so reads start from those and keep
  every cookie X sets on their own answers, a rotated `ct0` included, for
  the next read. A sign-in that saves other cookies starts again from them.
- A redirect is never followed. One to `/account/access` or
  `/account/suspended` answers `checkpoint`, one to a sign-in page, the
  front page or another site `not_signed_in`. A deleted `auth_token`, a
  401 or a 403 with X's code 32, 89 or 353 answers `cookies_rejected`. Any
  other 403, 326's locked account included, answers `checkpoint`. A 429
  answers `rate_limited`. Any other answer comes back as itself.
- A body past 4 MiB answers `too_large`. Each request gives up after 30
  seconds.
- A read that fails prints one line to stderr, `code=<step>_<why>`, such as
  `code=x_following_page_http_403`. The answer's own `code` stays as above.
  A read the program's own stop cut off prints nothing.

  | Step | What failed |
  | --- | --- |
  | `x_session` | the account's kept cookies (`no_cookies` only) |
  | `x_home_page` | the signed-in page `/home` |
  | `x_main_script` | the client's main script |
  | `x_chunk` | a user-page chunk, when no script that loaded names the operation |
  | `x_search` | the people typeahead |
  | `x_user` | `UserByScreenName` |
  | `x_mutuals_page` | `FollowersYouKnow` |
  | `x_following_page` | `Following` |

  | Why | When |
  | --- | --- |
  | `dns`, `timeout`, `no_answer` | the name didn't resolve, 30 seconds passed, or the request failed another way |
  | `body_cut`, `too_large` | the body broke off, or is past its limit |
  | `http_<status>` | any other status than the step takes, a 401 and a 403 included |
  | `rate_limited` | a 429 from the site (a script's 429 is `http_429`) |
  | `token_deleted` | the answer deletes `auth_token` |
  | `to_sign_in`, `to_checkpoint` | a redirect that answers `not_signed_in` or `checkpoint` |
  | `no_script_other_host` | `/home` names its main script on a host other than `abs.twimg.com` |
  | `no_script_relative` | `/home` names its main script by a relative path |
  | `no_script_small` | `/home` names no main script and is under 20 KB |
  | `no_script_no_client` | `/home` is 20 KB or more and `client-web` is nowhere in it |
  | `no_script` | `/home` names no main script the program can read, and none of the four above fits |
  | `no_query_id` | the scripts loaded and none names the operation |
  | `not_json`, `graphql_errors` | a 2xx whose body is no JSON, or holds GraphQL errors and no data |

  An `http_<status>`, `not_json` or `graphql_errors` from X's API that isn't
  a refusal above still comes back as a page, `ok` true, since Companion
  reads it for itself.

### New Chats

Only WhatsApp answers `contacts.check`. WhatsApp, LinkedIn and X start
one-to-one Chats with `chats.create` (LinkedIn's is below, X's after this
section's IDs), and every Network but Roam makes groups with it. The rest
answer `unsupported`.

`contacts.check` asks WhatsApp which phone numbers have an account, through
whatsmeow's `IsOnWhatsApp`. It opens no Chat, stores nothing in the account's
folder, and sends nothing anyone sees.

    request   {"method": "contacts.check", "params": {"account": "whatsapp:15555550100",
               "phones": ["+15555550123", "+15555550199"]}}
    answer    {"contacts": [{"phone": "+15555550123", "on_network": true, "user": "lid-123456789012345"},
                            {"phone": "+15555550199", "on_network": false}]}

- `phones` holds 1 to 20 numbers, each in E.164: `+` and 7 to 15 digits, the
  first not 0. An empty list, more than 20, or one malformed number answers
  `bad_request` before anything goes out. A number listed twice is answered once.
- `user` is the WhatsApp user ID that members and senders carry: the bare
  number, or `lid-` and a hidden ID. It is absent when `on_network` is false.
- WhatsApp flags an account that checks many numbers, so each account may
  send at most 60 numbers to WhatsApp in any rolling hour, counting the
  numbers `chats.create` checks. A call that would pass that answers
  `rate_limited` and sends nothing. A number checked within the hour is
  answered from that first answer and does not count. When numbers went out,
  and how many, is kept in `writes.db`, times and counts only and dropped
  after the hour, so the limit holds across a restart or a crash. The
  answers and user IDs are kept in memory only and start again with the
  program, so after a restart a number counts again when asked again.
- A failure at WhatsApp answers `network_error`; its numbers stay counted.

`chats.create` makes or finds a Chat, under a write key like every write.

    request   {"method": "chats.create", "params": {"account": "whatsapp:15555550100",
               "key": "k-1", "members": ["+15555550123"]}}
    request   {"method": "chats.create", "params": {"account": "whatsapp:15555550100",
               "key": "k-2", "members": ["lid-123456789012345", "+15555550124"], "name": "Test Group"}}
    answer    {"method": "chats.create", "status": "done",
               "result": {"chat": "whatsapp##15555550100##123456789012345@lid"}}

- One member and no `name` is the one-to-one Chat with that member: the one
  that exists, or a new one. It sends nothing anyone sees. A `name` makes a
  new group through whatsmeow's `CreateGroup` with 1 to 20 members besides
  the account. Several members with no `name`, more than 20, or a `name`
  that is blank, has a control character or runs past 100 characters
  answers `bad_request`.
- Each member is one of three things. A `user` that `contacts.check`
  answered with `on_network` true since the program started. The `id` of a
  member, other than the account, of any Chat the account's store holds, as
  `chats.get` lists it, such as a group's member known only by a `lid-` ID
  with no number; this checks no number and counts nothing. Or a number in
  E.164, which the program checks then under the same limit. Anything else,
  and a number not on WhatsApp, answers `bad_request`, and an unknown user ID
  is refused before any number goes out. The store outlives the program, so
  a member's ID still works after a restart, but a user ID only a check
  answered does not: a caller passes the number, or checks it again, and
  either counts against the hour. A key seen before the restart still
  answers what it did.
- A one-to-one Chat by a `lid-` ID is the same Chat a create by that
  person's number gives: WhatsApp's connector keys every new one-to-one
  Chat by the hidden ID. An older Chat still keyed by the number, which the
  connector moves to the hidden ID at start when it knows that ID, or on
  that Chat's next message, is a second Chat until then, by either input.
- `result.chat` is the Chat ID every other method takes, so `send` can follow.
- A group on LinkedIn, Instagram, X or Slack follows the `groups` rule `hello`
  gives for it. Its members are user IDs in the Network's own shape, never
  the account's own and never a number. Anything else answers `bad_request`
  before anything goes out. One request makes the group, and it is never sent
  again. The Network's own refusal answers `not_done` with `result.refusal`,
  as LinkedIn's below. Any other failure from the call on is `unsure`: the
  group may exist, so a caller doesn't try again under a new key.
- `result.unnamed` is true when the group was made but couldn't be given its
  name.
- The key answers as `send`'s does in `send.status`. A key seen before
  answers what it did and checks and makes nothing, so a retry never makes
  a second group. A key used by another method, or by a `chats.create` with
  other members or another name, answers `key_reused`; the members may come
  in any order. `writes.db` keeps a digest of the members and name, not the
  members or the name. A group
  whose making failed after it may have reached WhatsApp is `unsure`.

`hello` carries `writes_instance`, an ID made with `writes.db`. It stays the
same across restarts and changes only when `writes.db` is made new. A new file
answers `never_started` for every key the old one held, sent or not. So a
caller keeps the last `writes_instance` it saw, and when `hello` gives another
value it treats every key it sent before as unknown: it never sends one of
them again without asking the Owner.

IDs:

- account: `<network>:<account>`, such as `whatsapp:15555550100`
- Chat: `<network>##<account>##<the Network's own Chat ID>`, such as
  `whatsapp##15555550100##15555550123@s.whatsapp.net`
- message: the connector's own ID, opaque, and only unique inside its Chat

The error codes are the constants in `internal/protocol/protocol.go`.

`chats.create` on X starts the one-to-one Chat with one person, by their X
user ID, through the connector's own start (`CreateChatWithGhost`), the
Owner's decision 43. With 2 to 20 user IDs, and a `name` or none, it makes a
group, the Owner's decision of 2026-12-17.

    request   {"method": "chats.create", "params": {"account": "x:5550000001",
               "key": "k-4", "members": ["5550000004"]}}
    answer    {"method": "chats.create", "status": "done",
               "result": {"chat": "x##5550000001##5550000001-5550000004"}}

- The one member is an X user ID: 1 to 25 ASCII digits, and never the
  account's own. A group takes the same IDs. A number in E.164, a `name`
  with one member or any other ID answers `bad_request` before anything goes
  out. X checks no numbers, so there is no `contacts.check` and no hourly
  count.
- It finds the conversation the account already has with them, or names a
  new one. The connector asks X whether the account may message the person
  and names the conversation from the two user IDs. It sends nothing, so
  there is no `opening`, and the person sees nothing until a `send`. The
  Chat's details come from X as for any new Chat.
- Since nothing was sent, every one-to-one failure answers `not_done`. When
  X says the account can't message the person, `result.refusal.reason` is `refused`,
  and when X rate limits the call, `rate_limited`; neither carries a
  `status`, since the connector's is its own and not X's. The same key asked
  again gives the same answer and doesn't reach X.
- The Chat it gives is recorded as one a `chats.create` gave, as on
  LinkedIn, and `send`, `react`, `unreact`, `edit`, `delete` and `markRead`
  reach it after that, unless it is a message request: then only `markRead`
  and a text `send`, which accepts it, as for any X request.
- X's connector makes no group, so the program does (`MakeGroup` in
  `internal/bridge/x_group.go`), with the requests X's web client makes. It
  reads each member's X Chat public key, asks X for a conversation ID, which
  makes nothing anyone sees, and then sends one create. That holds the
  group's new key wrapped for each member, the name encrypted under it, and
  two events signed with the account's key.
- A group fails with `not_done` before its create: a member with no X Chat
  key, one X says the account may not add (`refused` for both), or X's own
  refusal. After it, a 400, 401, 403, 404, 422 or 429, or an error code of
  X's that says it refused the request, is `not_done` too. Anything else is
  `unsure`.
- The group's key is kept in the account's folder before the create goes
  out, so the group reads when X sends it, even after an `unsure`. A refused
  create leaves that key stored, and no Chat shows. X's own
  client opens the group that exists when an unnamed one has the same people;
  the program makes a new one.

### Leaving a Chat

`chats.leave` takes the account out of a group or a channel at the Network,
under a write key like every write. On X it also takes a one-to-one Chat,
which it deletes for the account alone.

    request   {"method": "chats.leave", "params": {"chat": "whatsapp##15555550100##120363000000000001@g.us", "key": "k-3"}}
    answer    {"method": "chats.leave", "status": "done"}

- The order of checks: a request that names no account's Chat answers as
  any write does (`bad_request`, `unknown_network`, `unknown_account`). Then
  a key seen before answers what it did, before any other check, since the
  first leave makes the Chat one that can't be left. Then a signed-out
  account answers `not_signed_in`, a Chat that can't be left `unsupported`,
  and a missing key `key_required`. None of these uses the key.
- A Chat can't be left when its Network leaves nothing (`hello`'s `leave`),
  when it is one-to-one on any Network but X, a message request, one the
  store does not hold, one the account already left or whose leave mark
  can't be read, one bridgev2 counts another sign-in in, or when the
  Network's own rule refuses it: Slack and Roam leave channels and no
  group DM, and X leaves no X Chat group.
- Two leaves of one Chat take turns, so one's refusal never clears the
  mark the other counts on, and two under one key answer alike: the second
  waits for the first, then answers what it did.
- `done` says the Network took the leave. The Chat is marked left,
  `chat.changed` with the reason `gone` goes out once, the account leaves
  its `members`, and `chats.list` leaves it out unless asked with
  `left: true`. Its history stays: its row,
  messages, members, reactions and fetched files are kept, and `chats.get`,
  `messages.page`, `messages.get` and `file.get` still answer for it, with
  `left: true`; `messages.page` with `older` answers from the store alone.
  A left Chat takes no other write (`not_own_chat`): a send, reaction,
  edit, delete or read mark that came in while the leave waited on the
  Network goes after it and is refused. A change the Network reports for
  it sends no `chat.changed`, and none sent as the leave ends follows its
  `gone`.
- `not_done` says the Network surely refused, and the Chat is as it was. A
  refused retry of an `unsure` leave keeps that leave's mark.
- `unsure` says the answer was lost. The Chat stays listed, takes writes,
  and can be left again under a new key, which changes nothing more if the
  first one took.
  It is marked leaving from before the Network is asked, so when the Network
  then reports the Chat deleted, as X does after a leave, or the account out
  of it, its history stays, the account leaves its `members`, and it is
  marked left and goes once.
- The Chat comes back only on evidence newer than its mark's time: the
  account's own join with a later time, or a message sent after it
  (someone writing again in a one-to-one Chat X deleted), live or in a
  run. The mark clears, the account is a member again, and `chat.changed`
  goes out with the reason `created`. A join with an older time or none,
  such as bridgev2 ensuring the account is in the room after a restart,
  and the Chat's room made again, which carries no time, are no return.
  The same rule holds while the Chat is marked leaving, against the last
  try's time. A leave the Network reports by the account's own member
  change is timed by the Network's clock. A sign-in again keeps a kept
  Chat left unless the new sign-in brought it again.

Each Network leaves through its connector, called in the Chat's turn of
bridgev2's queue, through the sign-in bridgev2 counts in the Chat. The
Session keeps the mark: it is made in that turn, under the Chat's lock that
every write takes for reading, and stored there once the Network answers,
so nothing the Network reports in an earlier turn undoes it.
bridgev2's own record of the Chat stays, so the Network's report of the
leave updates it:

- WhatsApp: whatsmeow's `LeaveGroup` for a group, as the phone's Exit group
  does, and `UnfollowNewsletter` for a Channel. Only its own checks before
  asking (no client, no connection, not signed in) are `not_done`: a lost
  connection or an IQ error can follow a leave WhatsApp took, so they are
  `unsure`.
- Instagram: the connector's membership handling (`LeaveGroup`). It looks up
  the account's Instagram ID first and fails without one, so with none found
  the program calls the client's `LeaveGroup` itself.
- LinkedIn: the connector's membership handling, which removes the account
  from the conversation's participants.
- Slack: the connector's membership handling, which leaves the channel
  (`conversations.leave`). Slack refuses a leave of the default channel.
- X: the connector's chat delete for the account alone. For a group of
  X's older direct messages, whose ID is a bare number, that is X's own
  leave (the REST delete). For a one-to-one Chat it deletes the
  conversation for the account without touching the other person's copy,
  which is what X's "Leave conversation" does there. An X Chat group, the
  encrypted kind whose ID is `g` and digits, has no `can_leave` and
  answers `unsupported`: the connector's delete for it
  (`DeleteXChatConversation`) only takes the group out of the account's
  inbox, the account stays a member, and others' messages keep coming and
  bring it back. The User's first live leave, on 2026-12-11, showed it.
  Leaving one needs an MLS membership change the connector doesn't send.
  `xLeavable` in `x.go` is X's whole rule.
- Roam: Roam's own Leave Channel call (`crpc_grp_LeaveGroup`) with the
  channel's group address, which takes only the account out. Only a plain
  channel Roam has sent since the program started can be left: Roam has no
  leave for a group DM, and a meeting or magicast Chat is left out until
  it is known that the call takes one. The answer's `memberOfGroupIds` and
  `permissions.isExistingMember` decide `done`. One that doesn't say the
  account is out, any error answer, a write that failed, or a socket that
  closes after it, is `unsure`: Roam's refusal reads the same as the
  relay's report of a backend that may have taken the leave and then timed
  out. A throttle, or no socket before the call is written, is
  `not_done`. Whether Roam refuses a roam's default channel or a last
  admin is not known; such a refusal reads as `unsure`.

### Muting a Chat

`chats.mute` mutes or unmutes a Chat for the account, under a write key like
every write. `until` is `-1` for a mute with no end and `0` to unmute, the
values of Beeper's mute account data. It takes no timed mute: LinkedIn and
X have none and would read one as an unmute, so Companion ends a timed mute
itself.

    request   {"method": "chats.mute", "params": {"chat": "x##5550000001##5550000001-5550000002", "key": "k-4", "until": -1}}
    answer    {"method": "chats.mute", "status": "done"}

- The order of checks: an `until` that is missing, or neither `-1` nor `0`,
  answers `bad_request`. Then a request that names no account's Chat answers as any
  write does. Then a signed-out account answers `not_signed_in`, a Session
  that doesn't mute `unsupported`, a Chat the store doesn't hold or one the
  account left `not_own_chat`, and a missing key `key_required`. None of
  these uses the key. `guardMute` asks no write scope: a mute reaches no one
  but the account, so a message request and a Chat other writes can't reach
  take one.
- `done` says the Network took the mute. The Chat's `muted_until` then
  holds it, `-1` stored as `253402300799999` (bridgev2's
  `event.MutedForever`), as when the Network reports a mute with no end, and
  `chat.changed` goes out with the reason `mute`. Both happen in the Chat's
  turn, so a mute the Network reports afterwards lands after it. A key seen
  before answers what it did and reaches nothing.
- `not_done` says the Network surely refused, and `unsure` that the answer
  was lost. Neither changes the store. A mute the Network took that the
  store then fails to record is `unsure` too; where the mute is Companion's
  own, that failure is `not_done`.

Each Network mutes through its connector's mute handling
(`HandleMute`), called in the Chat's turn of bridgev2's queue through the
sign-in bridgev2 counts in the Chat, with the content bridgev2 would build
from Beeper's mute account data. Once the connector takes it, bridgev2's own
record of the account in the Chat holds the new mute, as it would after the
Network reported it, so a later change made on the phone reaches the store.

- WhatsApp: an app state mute, with no end.
- Instagram: the thread's mute, with no end.
- LinkedIn: the conversation's notification status.
- X: X's mute of the conversation.
- Slack and Roam: their connectors have no mute, so the mute is
  Companion's own: it is stored and reaches no Network.

The tests hand the mute to a stand-in connector, so no test reaches a real
connector's `HandleMute`.

### Pinning a Chat

`chats.tag` pins or unpins a Chat for the account, under a write key like
every write. `tag` is `m.favourite` to pin and `""` to unpin: the tag Beeper
gives a pinned Chat, which is also the one `tag` holds in `chats.list` and
`chats.get`. It takes no other tag, so Low Priority stays the Network's.

    request   {"method": "chats.tag", "params": {"chat": "x##5550000001##5550000001-5550000002", "key": "k-5", "tag": "m.favourite"}}
    answer    {"method": "chats.tag", "status": "done"}

- The order of checks: a `tag` that is missing, not a string, or neither
  `m.favourite` nor `""` answers `bad_request`. Then a request that names
  no account's Chat answers as any write does. Then a signed-out account
  answers `not_signed_in`, a Session that doesn't tag `unsupported`, a Chat
  the store doesn't hold or one the account left `not_own_chat`, and a
  missing key `key_required`. None of these uses the key. `guardTag`, like
  `guardMute`, asks no write scope: a pin reaches no one but the account.
  A leave still unsure lets a pin through, and the pin's turn reads the
  leave mark again, so one the Network confirmed meanwhile refuses it.
- `done` says the Network took the pin. The Chat's one `tag` then holds it,
  replacing any other, and `chat.changed` goes out with the reason `tag`,
  both in the Chat's turn. A key seen before answers what it did and
  reaches nothing.
- `not_done` says the Network surely refused, and `unsure` that the answer
  was lost. Neither changes the store. A pin the Network took that the
  store then fails to record is `unsure`; where the pin is Companion's own,
  that failure is `not_done`.

Each Network pins through its connector's room tag handling
(`HandleRoomTag`), called in the Chat's turn through the sign-in bridgev2
counts in the Chat, with the content bridgev2 would build from Beeper's room
tags account data. This follows each connector's own meaning of Beeper's
favourite, as Beeper's app does:

- WhatsApp: an app state pin.
- Instagram: the thread's pin.
- X: the conversation's pin, under the connector's `pinned_tag`, which is
  `m.favourite`.
- LinkedIn: the conversation's star, LinkedIn having no pin.
- Slack: the channel's star, Slack having no pin of a conversation. A
  Slack sign-in that isn't a real user takes no star, so the pin is
  Companion's own there.
- Roam: its connector has no tag handling, so the pin is Companion's own:
  it is stored and reaches no Network.

The program doesn't bridge the tags a Network reports (bridgev2's
`only_bridge_tags` is empty), so a pin or unpin made on the phone doesn't
reach the store; `tag` is what `chats.tag` last wrote. The tests hand the pin
to a stand-in connector, so no test reaches a real connector's
`HandleRoomTag`.

### LinkedIn

A LinkedIn Chat's ID is the conversation's URN as LinkedIn gives it, case
kept: `linkedin##<account>##urn:li:msg_conversation:(...)`. The account is
its profile ID, and every person's Handle is a `network_id` with their
profile ID. The program lists the 200 most recent conversations at sign-in,
and an older one once LinkedIn sends an event for the conversation itself
with new activity, or the next connect's sync finds it. A lone message in
an unknown conversation is not enough: the connector has no Chat details to
give for it, and bridgev2 drops the message, which the Chat's first read
fetches again once it exists. Each sync also stops at 200, so if more than
200 conversations change while the program is off, the rest wait for their
next activity.

`chats.create` on LinkedIn starts the one-to-one Chat with one person, by
their profile ID, through the connector's own start (`CreateChatWithGhost`),
the Owner's decision of 2026-11-24. With a `name` and 2 to 20 profile IDs it
makes a group (`CreateGroup`), the Owner's decision of 2026-12-17.

    request   {"method": "chats.create", "params": {"account": "linkedin:ACoAA...",
               "key": "k-3", "members": ["ACoAA..."]}}
    answer    {"method": "chats.create", "status": "done",
               "result": {"chat": "linkedin##ACoAA...##urn:li:msg_conversation:(...)",
                          "opening": {"message": "...", "deleted": true}}}

- The one member is a profile ID in the connector's shape: `ACoAA` and 39
  characters in all, letters, digits, `-` and `_`, and never the account's
  own. A group takes the same IDs, and needs its `name`. A number, a `name`
  with one member, two members with no `name` or any other ID answers
  `bad_request` before anything goes out. LinkedIn checks no numbers, so there is no
  `contacts.check` and no hourly count.
- It finds the conversation the account already has with one person, or
  makes one. A group is always a new one, and gets the same opening message. LinkedIn makes a conversation only by sending into it, so the
  connector then sends "New chat" as the account. The program waits up to 6
  seconds for that message, deletes it for everyone as soon as it arrives,
  and names it in `result.opening`: its `message` and `part`, and `deleted`,
  false when the delete failed. They may have seen it, or may see that a
  message was deleted. No `opening` means none arrived in time, as for a
  conversation that was there before.
- From the call on, a failure is `unsure`, since the connector may have
  sent, except when LinkedIn refused the one request that makes the
  conversation and sends "New chat": a 4xx or LinkedIn's 999. That answers
  `not_done` with `result.refusal`: `reason` is `refused` (such as someone
  the account may not message), `rate_limited` (429), `signed_out` (401) or
  `blocked` (999), with LinkedIn's `status`; LinkedIn's own error code isn't
  kept, since it could hold an ID. The same key asked again gives the same answer and doesn't
  reach LinkedIn. A 3xx or 5xx, a timeout and a lost connection stay
  `unsure`.

      answer    {"method": "chats.create", "status": "not_done",
                 "result": {"refusal": {"reason": "refused", "status": 403}}}
- The Chat it gives is recorded in the account's `messages.db` as one a
  `chats.create` gave, and `send`, `react`, `unreact`, `edit`, `delete` and
  `markRead` reach it after that, whether the conversation was new or not.
  Every other LinkedIn Chat takes no `edit` or `delete`. Signing out removes the record with
  the folder, and a Chat the Network deletes loses it.

No LinkedIn Chat is own. `send`, `react`, `unreact` and `markRead` reach any
Chat LinkedIn has sent that is not a message request, the Owner's decision of
2026-12-06, and `markRead` a message request too. A `send` with text and no
file, a reply among them, reaches a message request as well and accepts it,
the Owner's decision of 2026-12-11 (see "Writes" above). Its row reads
`sendable: true` and `writable: false` until LinkedIn says the request is
accepted. The connector marks the whole conversation read, whatever `up_to`
names. `edit` and `delete` reach only a Chat a `chats.create` gave. `deliver`
holds the same rules (`fitsSentChat`), and lets a reaction through only with
one emoji, on a message bridgev2 holds in that Chat. Edits and removals
LinkedIn sends are stored as for WhatsApp.

`messages.page` answers `start: true` once the Chat's history task is done,
which the connector marks when LinkedIn answers a request for older messages
with none.

### Slack

One sign-in is one workspace, so two workspaces are two accounts. The IDs
keep Slack's own upper case:

- account: `slack:<TEAM>-<USER>`, such as `slack:T0INVENTED-U0INVENTED`
- Chat: `slack##<TEAM>-<USER>##<TEAM>-<CHANNEL>`, such as
  `slack##T0INVENTED-U0INVENTED##T0INVENTED-C0INVENTED` for a channel and
  `...##T0INVENTED-D0INVENTED` for a DM. A channel's ID starts with `C`, a DM's
  with `D`, and a group DM's or older private channel's with `G`; `channel`
  and `kind` say which it is, not the letter.
- a person, as `sender` and a member's `id`: `<team>-<user>` in lower case,
  such as `t0invented-u0invented` for the account itself. Every Handle is a
  `network_id`.

The sign-in is the `token` flow, one cookies step on `https://slack.com/signin`.
Its two fields are `auth_token`, the `xoxc-` token, read by the step's script
(the `special` source `fi.mau.slack.auth_token`) or from the `token` field of
a request to the workspace's API, and `cookie_token`, the `d` cookie on
`slack.com`. Submitting them makes the connector's first request to Slack. A
refused token or cookie answers `cookies_rejected`, Slack's rate limit
`rate_limited`, and a deactivated account or workspace `account_suspended`.

The connector syncs every DM, group DM and channel the account is in,
archived channels among them, unmuted, with `dm_only` off. It lists them
with `users.conversations`, 200 a page, rather than the example's boot
answer, which holds only the DMs open in Slack's sidebar. Each new Chat's newest 50
messages come in as it is made, each thread's first 50 replies with them, and
the rest of its history follows in the background queue, one page per Chat
at a time. Slack allows about 50 history calls a minute per workspace
(`conversations.history` and `conversations.replies`, its Tier 3). The
program starts those calls at least 1.5 seconds apart for each account, so
each workspace keeps its own pace of at most 40 a minute, and the connector
waits out a 429 for its `Retry-After`, up to five times per call. Every other
call to Slack passes unpaced. A first sign-in to a big workspace therefore
takes a while: 300 Chats with no threads take at least 7.5 minutes before
their newest messages are all in, and longer with threads, one more call
each, and with the background queue's pages, which share the same pace.

The workspace's own space is no Chat. A thread reply is stored as a message
of its Chat whose `reply_to` is the thread's first message. As in Slack, a
reply kept in its thread counts toward neither the Chat's `unread` nor its
`unread_mentions`; one also sent to the channel counts as any message does.
Reading a thread in Slack changes nothing here: the Chat's `read_up_to` and
`unread` move only when the Chat itself is read.

`--debug-log` holds Slack's logs only down to debug level. At trace level
the connector turns on slackgo's own debug, which writes each of Slack's
answers whole, the cookies it sets among them.

Slack ends a session with `invalid_auth`, `not_authed`, `token_revoked` or
`token_expired`, or its socket's invalid-auth event. Each reads as
`signed_out_by_network`, as do a deactivated account, a disabled workspace
and removal from the workspace.

Writes reach any Chat Slack has sent: DMs, group DMs and channels, as on
Instagram (`existing_chats`, the Owner's decision of 2026-11-30). `hello`
says `existing_chats` for `slack`, and each Chat's `writable` says whether a
write may go there now. The program starts no Slack DM. `chats.create` with
2 to 8 of the workspace's people and no `name` opens a group DM, the Owner's
decision of 2026-12-17. When the same people already share one, Slack gives
that one back. It tells nobody until a message goes in. The own Chat is
the DM with yourself, Slack's "message yourself"; the connector makes it
only once Slack has a message in it.

A Chat kept history brought back is shut to writes until Slack sends it to
the new sign-in. `messages.page` with `older` still loads its history: it
asks Slack for the Chat as this sign-in sees it (`conversations.info`),
which refuses a channel the account is not in, and makes the Chat's room
from that answer, under the key Slack gives, after which the Chat is
writable as one Slack sent. A Chat stored under another key, or under
another workspace's team, is refused. Whether the account is in a channel
is asked of Slack each time, not read from the connector's copy, which it
keeps for an hour.

### Roam

The program's own connector speaks Roam's private client protocol, read
from Roam's desktop app: a socket at `wss://ro.am/messaging` whose calls are
relayed to Roam's backends, pushes through a per-client mailbox, and files
through a tus server at `uploads.ro.am`. Roam can change it without notice.
A socket Roam closes with code 4002 means Roam updated its protocol: the
account stops with `stopped_by_network` and makes no retry, as do 1008
(blocked) and a refused upgrade. Code 4003 (throttled) reads as
`temporarily_banned`. Throttle frames hold back that kind of call until they
run out. Each socket reads the mailbox when it opens, and a push that comes
live before that read is done waits for it, so pushes apply in mailbox order.

- account: `roam:<email>`, the email in lower case, such as
  `roam:owner@example.invalid`. Two emails are two accounts.
- Chat: `roam##<email>##<chat ID>`, Roam's Chat ID, a UUID.
- a person, as `sender` and a member's `id`: Roam's address ID, a UUID, the
  account's own among them. Every Handle is a `network_id`.

The sign-in is the `roam` flow, one cookies step with no fields. Its `url` is
the one-time login page Roam's server gives the connector's own anonymous
socket, and `wait_for_url_pattern` is Roam's page for a signed-in desktop
client, `^https://ro\.am/r/#/login/desktop/success`. The window reads
nothing: Roam pushes the account's token to that socket once the sign-in
works, and `login.submit` with empty `fields` waits up to 25 seconds for it.
A `coupon` field, a `roamhq://auth-token-coupon/<id>` link or its ID, is
redeemed in its place when one is given. The sign-in's socket closes after
15 minutes.

The connector lists the inbox's `chats`, `groups` and `meetings` lists, every
page at sign-in and the first page of each on a reconnect. Channels and
meeting Chats are channels named after their group; an address Chat of two
is a DM and a bigger one a group DM. A confidential Chat, whose messages Roam
does not keep, is left out. Each new Chat's newest page comes in as it is
made, and the rest of its history in the background queue, one call a
second for each account. A thread reply is stored as on Slack.

Roam sends reactions and typing only to a client watching the Chat, so the
connector watches each Chat with a message in the last day, at most 20, the
most recent first. A reaction elsewhere comes in with its message's
history.

A custom emoji reaction is stored under its `emojiText`, such as
`:invented:`, the key Roam takes it back by. Its `code`,
`:invented::<fileId>:`, names the asset that holds its picture, and the
connector also reads Roam's list of the account's custom emoji
(`crpc_customEmoji_ListCustomEmoji`) on each connect, and again at most
every 10 minutes when a reaction names a code it doesn't know. Each code's
asset is kept on the login in `bridge.db`, so pictures draw after a restart
before the list answers. One code may name a different picture in each
workspace, so a Chat's own reactions decide its picture there, and the
list, where its first wins, answers only for a Chat whose reactions never
named the code. A fresh list replaces the kept one, and the login keeps at
most 5000 codes from the list and 5000 from reactions, the newest first. The picture downloads as other assets do, from the signed link Roam
gives or from `/assets/<fileId>/content/emoji.webp` with the token. Taking
back the account's own custom reaction sends its `code` with its
`emojiText`, as Roam's app does.

`react` takes a custom emoji by its name, `:invented:`, and sends it as
Roam's app does: `emojiText` with the name and `code` with the asset of its
picture in that Chat, by the same lookup that draws it. Roam's list spans
every workspace the account is in, as Roam's own picker does, so any name
on it is offered in every Chat. A name whose picture the connector doesn't
know in the Chat answers `bad_request` before the key is used, and should
the picture go between that check and the send, the reaction answers
`not_done`: it never goes out as a bare name with no picture. `unreact`
with a name takes back only that one of the account's reactions, with its
code.

Writes reach any Chat Roam has sent (`existing_chats`, as on Slack). A read
mark goes out with the account's own addresses in the Chat. A file goes up
as an asset, an item and its bytes through tus, then a message that carries
the item. The program starts no Roam Chat. The own Chat is the address Chat
with the account alone, once Roam has sent it. `chats.leave` leaves a
channel (see "Leaving a Chat").

`--debug-log` holds the account's email as its login ID, as WhatsApp's holds
a phone number. It never holds the account's token or a message's text.

## Build and test

    go build -o bin/companion-bridges .
    go vet ./...
    go test ./...

The tests run on a fake Network and never touch the internet.

`messages.db` carries its layout's version, and a binary refuses a file from
a newer layout. Binaries from before commit c4fa4f7 have no such check and
open any folder. So a change to the layout must either keep those old
binaries' writes working on the new layout, or add a refusal that they obey.

Layout 2 adds three columns to `chats`: `avatar`, `read_id` and `read_ts`,
each with a default. A folder from 74985f1 or 1ea3add (layout 0) or 44f9be3
(layout 1) opens and keeps everything. Binaries from before c4fa4f7 name
every column they write, so their writes still work on layout 2; binaries
from c4fa4f7 on, 44f9be3 among them, refuse a layout 2 file.

### Running an older binary on a newer folder

Binaries 74985f1, 1ea3add, 44f9be3 and 3c93111 remove every `.old-` folder at
start without a join, settle every `.pending-` folder, and leave any other
folder whose name starts with `.` alone. So this binary names a folder it
keeps after a failed join `.aside-`, and a folder `history.delete` is removing
`.gone-`. After a downgrade:

- A `.aside-` folder is neither opened nor removed. Its history does not show
  until this binary, or a later one, starts again and joins it.
- A `.gone-` folder stays on the drive until this binary starts again and
  removes it. An older binary never opens it.
- A folder with kept history opens in 3c93111 as signed out with its history,
  and in 1ea3add and 74985f1 as signed out. 44f9be3 refuses its layout 2
  `messages.db` and lists it as `folder_did_not_open`.
- A `kept` file whose second line is `untold` reads as any other to a binary
  that knows `kept`: the account stays signed out with its history, and no row
  says `untold`. Those binaries know neither `--off`, which they refuse with
  exit code 2, nor `networks.off`.

`go.mod` pins the connector and mautrix-go to exact commits.
