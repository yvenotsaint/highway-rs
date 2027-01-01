# Changelog

## Unreleased

- The Google Sheets client no longer has a default gateway address. Set yours once in Highway -> Configure Gateway URL / Token. Until then it sends nothing.

## 0.8.0

Private data and fairer treatment of slow clients on the websocket gateway, balances and positions of five more crypto exchanges, and a record for each account that says whether it is complete.

**`hw-adapter-okx-priv`, `hw-adapter-bybit-priv`, `hw-adapter-bitget-priv`, `hw-adapter-deribit-priv` and `hw-adapter-binance-priv` have never run with a real key.** Compare what they show with the exchange before you rely on it.

### Upgrading

- `hw-core` refuses to start if two entries of `[rbac]` have the same token.
- An accounts file or `--entity` with the owner `OPS` is refused.
- Two adapters can no longer share a ring. Give each its own.
- Behind a proxy, start `hw-client-gateway` with `--max-failed-logins 0`.
- Before you use `--private-data`, raise `max_sessions` of `hw-core`, and give both programs the same access file.
- For hundreds of clients with private data and several 100,000 records a second, raise `broadcast_capacity` of `hw-core` too. Otherwise all clients lose the trades of a moment, and are told so, when many log in at once or rights change. See chapter 5.
- Programs in Rust that match on `ServerMsg`, `MsgType`, `RecordKind` or `RingError` need the new variants.

### Gateway for clients

- **`hw-client-gateway` could send a book in the middle of an update**, with the default interval and any other above 50 ms. It now waits for the last part. For an adapter that marks none, only the first book waits, for about half a second. This also holds after a lost connection to `hw-core`, for a thread that fell behind, and for parts that `hw-core` still sends from before a whole book.
- **`hw-client-gateway` could keep old values from a slow client for ever**, without marking them, if the client asked for more than its line takes. Now all its instruments get their turn. One book that waited also made the others of the same interval come up to 200 times a second.
- **Values and books of a slow client no longer wait behind its trades.** `hw-client-gateway` queues trades on their own, up to 1 MB as before, and gives each kind half of the line if there is not room for all. Private and public data take turns. The system keeps about 64 KB for a client instead of megabytes. In a test with 500 clients, values for a line of 80 KB a second were up to 4 seconds old instead of more than 20.
- `hw-client-gateway` marks closed instruments with `DELETED`, tells an outage of `hw-core` once and not every second, tells it also to clients that have only books and little room, and no longer closes a busy client with much waiting output as silent.
- `HighwaySocket`: after a reconnect, `values` and `book` of an instrument start over. Before, what the new `hw-core` did not send stayed and looked live.
- `HighwaySocket`: an instrument with a book and no values no longer stays `stale` for ever.
- `HighwaySocket`: the waits between attempts start over only after a connection of 30 seconds, and after 4011 (too many connections of the user) it waits 15 to 30 seconds. They also grow while `hw-core` starts again and again. Before, a client that was closed right after its login came back about once a second.
- `hw-client-gateway` counts unknown tokens as failed logins also if the access file has `[anonymous]`. If `hw-core` is slow, all clients get their turn when their tokens are checked again.
- **`hw-client-gateway` encodes each value and book once for all clients that want the same**, and serves clients with several threads (`--client-threads`, 2). Clients get one write every 5 ms at most, so a trade can come up to 5 ms later than before. New options set the intervals of values and books, and `--fast-for USER` allows down to 5 ms for programs.
- **`hw-client-gateway --private-data`** lets each client read its private data, through a connection of its own to `hw-core` with its own token. It is off by default. Raise `max_sessions` of `hw-core` first, see chapter 5.
- `hw-client-gateway` limits what one user or address can take: `--max-private-clients` (1,000), `--max-private-clients-per-user` (20, close code 4011) and `--max-failed-logins` (20 a minute, close code 4015). An IPv6 address counts by its first 64 bits. Patterns can have 256 bytes, tokens 4 KB. **Behind a proxy set `--max-failed-logins 0`.**
- Without an access file, `hw-client-gateway` checks tokens again about once a minute and closes clients whose token `hw-core` no longer knows.
- **`scripts/load-gateway.sh` puts up to thousands of simulated clients on `hw-client-gateway`** and shows processor time, memory, delays and errors. It fails if clients get too little, too late or not the last change, and if slow clients wait longer than their lines explain (`MAX_SLOW_DELAY`). The new program `hw-gateway-load` does it; it is not part of the release.

### `hw-core`

- **`hw-core` could send a `BookSnap` in the middle of an update**, after a subscription, after a client or `hw-core` itself fell behind, and with `throttle_ms`, and then send parts again that the book had already. Now it waits for the last part, or once for about half a second if the adapter marks none. The messages have not changed.
- **A client of `hw-core` that reads too slowly gets the latest values sooner.** Before, up to megabytes of older ones came first, and with `hw-client-gateway` private data of a slow client got older and older. A client that keeps up still gets every change. Values get their turn also if there are more trades than the client reads.
- **A client of `hw-core` with more values than fit into 1 MB at once could get some of them never**, if it set `throttle_ms`, and books could wait very long behind values. Now all of them take turns.
- **After a client of `hw-core` had fallen behind, it could get an older value once more after a newer one**, until the next change. Now older ones are left out.
- **`hw-core` does not start if two entries of `[rbac]` have the same token.** Before, the last one won. Programs with an access file or token file warn if others than its owner can write it, or read the token.
- `hw-gateway` no longer sends a newer value of one instrument before an older one of another that still waits for room.

### Account data

- **Clients can read what the exchange itself calls a holding**: the exact code, its name, the currency and the unit, in the new message `NameInfo` (0x25). Only a `Subscribe` with the new bit `CLASS_NAMES` (8) gets it, so older clients see no change. With that bit alone a client gets a list of its holdings. The three adapters for account data send names; `hw-adapter-moex-asts-priv` takes `unit` for a table of positions. `hw-core` keeps the names in `registry.snap`, which older versions can still read. `hw-tap --names` prints them.
- **Each account has a record that says whether it is complete**: `PRIV.<OWNER>.<ACCOUNT>.ACCOUNT` has the state, the number of holdings, the time of the last full load and an update number, in `STATUS` and the new keys `COUNT` (122), `UPDATE_NO` (123) and `LOADED_AT` (124). With them a client can see that holdings are missing, and when all of them are from one moment. Chapter 5 describes the record, chapter 4 the rule.
- **Operators see how many codes the accounts file lacks**, in `PRIV.OPS.SOURCE_<SOURCE_ID>.FEED` of each adapter for account data.
- **The owner `OPS` is reserved.** An accounts file or `--entity` with it is refused. Clients that read `PRIV.*` get the new paths too.
- **A ring takes only one program.** A second adapter with the same ring ends with an error instead of damaging the data of the first. `hw-core` warns at its start about adapters with the same `source_id`. Chapter 5 says how to run several adapters for account data.

### Account data of crypto exchanges

- **The new key `CASH_DEBT` (125)** is for everything that an account owes in a currency, with interest. `hw-adapter-okx-priv`, `hw-adapter-bybit-priv`, `hw-adapter-bitget-priv` and `hw-adapter-binance-priv` send it; Bitget tells it without interest.
- **The log of the crypto adapters shows only the host of a websocket, no longer the whole address**, because an address can contain a key.
- **New program `hw-adapter-okx-priv`**: balances and positions of any number of OKX accounts, each with a key that can only read. It refuses keys with more rights, and publishes only accounts that are in its accounts file. It follows the stream of each account and loads everything again every 60 seconds. Without the stream it loads every 10 seconds, also while an account has nothing that OKX would repeat. **It has never run with a real key.** See [chapter 5](docs/05-adapters-and-ops.md).
- **New program `hw-adapter-bybit-priv`**: balances and positions of any number of unified Bybit accounts, each with a read-only key. It loads positions and coins every 10 seconds, and a stream brings changes sooner. **It has never run with a real key.** See [chapter 5](docs/05-adapters-and-ops.md).
- **New program `hw-adapter-bitget-priv`**: balances and positions of any number of unified Bitget accounts, each with a read-only key. It loads positions and coins every 10 seconds and follows the stream of the first 80 accounts. Coin-margined positions are shown without values. **It has never run with a real key.** See [chapter 5](docs/05-adapters-and-ops.md).
- **New program `hw-adapter-deribit-priv`**: balances and positions of any number of Deribit accounts, each with a read-only key. A stream brings changes, and it loads positions every 5 seconds and balances every 10 seconds. **It has never run with a real key.** See [chapter 5](docs/05-adapters-and-ops.md).
- **New program `hw-adapter-binance-priv`**: balances and positions of any number of Binance accounts, each with a key that can only read: spot, futures, margin, options, portfolio margin, Earn, funding and P2P. It follows the streams of the account and loads everything again regularly. An early version read a demo account; **it has never run with a real key.** See [chapter 5](docs/05-adapters-and-ops.md).
- After an exchange has refused a request for account data, it is not asked again for 10 minutes, also while messages of the stream arrive.
- `hw-adapter-binance-priv`: if the question which wallets have money has not succeeded for three of its intervals (30 minutes), the account is no longer complete until it succeeds again.
- **Fixes to balances and positions of the accounts of crypto exchanges, found in a review.** In the shared table of `hw-crypto-priv`: an account is not complete while a part of it has not been heard of for too long, also an empty one (OKX, Bybit, Bitget, Deribit); a part that never loads no longer keeps an account in the loading state; an unchanged repeat of a message no longer keeps an ended holding alive; loads with an older time than a message count after three in a row that still say otherwise, and a later load that shows the holding after all takes that back. `Table` has the new functions `is_complete` and `repeats_ended`, `Schedule` has `hurry_after`, and `Corrections` has the new fields `same_change` and `overruled`.
- `hw-adapter-okx-priv`: a right that is missing for one call holds only that part, no longer the whole account; a newer change in a load no longer restarts the stream; a stream that still shows an ended holding is started again; a spot margin position of size 0 is closed; a message without a field of the total keeps its value; a status 403 makes all logins wait, and a pause of the time call holds nobody; the time of OKX is asked every 5 minutes.

### Libraries

- For programs in Rust: `ServerMsg`, `MsgType`, `RecordKind` and `RingError` (`InUse`) have a new variant, and `Contract` of `hw-plaza2` has two new fields.
- `hw-crypto` is ready for connections that need a key: `run_managed_ws_from` asks for a new address before every attempt, `run_managed_ws` also takes a bounded channel and connects again when it is full, `build_private_rest_client` follows no redirect, and `parse_exact_decimal` refuses a number instead of rounding it.
- **New crate `hw-crypto-priv`** for adapters that read the accounts of a crypto exchange: settings, key files, signing, the time of the exchange, one limit for the requests of all logins, and whose account it is.
- `AccountMap` of `hw-accounts` has the new function `accounts`.
- `hw-crypto-priv` also has the table of what an account holds. It decides which of two states is newer, closes a holding only when a message or repeated whole loads say so, and marks everything else in doubt as `STALE`. With it come item names that are never cut silently, exact sizes, the times of regular loads, and stand-ins for `hw-core` and an exchange behind the feature `test-support`.
- `hw-crypto-priv` can also send a `POST` that only reads, and create and renew the listen key of a stream. It still sends no `DELETE` and no body. A server's reason for closing a stream no longer puts long parts of the address into the log.

## 0.7.0

Rules for who sees which topics, a websocket gateway for many clients, account data of many clients on one login of MOEX, and account data of Hyperliquid. It also closes security gaps in `hw-core`. **Existing setups need changes before the upgrade, see below.**

Why 0.7.0: private paths, configs and public functions of several crates changed.

**Not yet tried on real systems:** the account adapters for MOEX have never run against the exchange. `hw-client-gateway` and the access rules have not run with many clients on a real network.

### Upgrading

- **Replace `hw-core` and all account adapters together.** With an old one of either, a position that was closed while its adapter was down keeps its old size.
- Look for a `token_sha256` that begins with `e3b0c442` in your config of `hw-core`: it is an empty token, and `hw-core` refuses to start with it. It also refuses a token with a wrong hash or an unknown role.
- Clients must log in within 10 seconds.
- `hw-http-gateway` and the functions for Google Sheets no longer give out `PRIV.*`, also with an access file. Read private data from `hw-core` with a token.
- `hw-adapter-moex-asts-priv` and `hw-adapter-moex-plaza2-priv` need a file with the owner of every account. Their paths change, so give the new ones to the roles of `hw-core`.
- Replace `hw-adapter-contrib` too: the old one accepts contributed values for private paths.
- `hw-http-gateway --admin-bind` does not encrypt and does not limit wrong logins. Keep it on `127.0.0.1` or behind a proxy with TLS.

### Security

- **Security: `hw-core` no longer starts with an empty token.** `deploy/highway.baremetal.toml` had the SHA-256 of an empty text as its example token. Whoever used it unchanged gave `PRIV.DESK1.*` to every client that logged in without a token. **Check your own config for a `token_sha256` that begins with `e3b0c442`.** The example now has a placeholder that `hw-core` refuses.
- `hw-core` also refuses to start if a token has a `token_sha256` that is not 64 hexadecimal digits, has neither `token` nor `token_sha256`, or has a role that does not exist. Before, such a token had fewer rights than intended, without a message. This also holds with `mode = "open"`.
- `hw-core` gives up on stuck clients sooner and holds less for them. **Clients must log in within 10 seconds** and are disconnected when they take none of their waiting output for 30 seconds. Until now, connections that never logged in stayed for good and could use up `max_sessions`.
- `hw-core` reports lost trades with one `SlowConsumer` and one `Gap` for each instrument once the client reads again, no longer with two for every trade. Those notices alone could take up 22 MB for one stuck client at the default capacity.
- **Contributed values can no longer replace private account data.** `hw-contrib` took paths under `PRIV.*`, so a value sent to `POST /v1/contrib`, also through `hw-http-gateway`, could replace the balance or position that an account feed had published. Such a path is now refused with `400` and the new `ContribError::PrivatePath`, in upper or lower case. Private paths that are already in the Redis or file store are left out at the start and named in the log. To upgrade, replace `hw-adapter-contrib`. If a private path was ever contributed, restart the account feed too, so that it sends the real values again.

### Who sees what

- **`hw-access-admin` is new**: it creates and changes `access.toml`, the file that says which user and which group sees which topics. A rule for a parent topic such as `MOEX.*` holds for everything below it, except where a more specific rule says otherwise. See "Who Sees What" in `docs/05-adapters-and-ops.md`.
- `hw-access` is new: the rules of that file as a library, with checked changes and an audit log.
- **`hw-core` can take its access rules from `access.toml`**: `access_file` under `[rbac]`. Market data can then be hidden too, per user and per group, by parent topic. A change of the file applies within about half a second, also to connected clients: hidden instruments end with a last stale notice, new ones arrive for earlier subscriptions, and a removed user is disconnected. Without `access_file` nothing changes. See "Access file" in `docs/04-protocol-and-rbac.md` and `deploy/access.example.toml`.
- **`hw-http-gateway --access-file`**: every request logs in as a user of `access.toml` and gets only the topics that the rules show. A hidden path is answered like one that does not exist, and a change holds from the next request. `POST /v1/contrib` then needs `contribute = true` for the user and a path that they see. Without the option nothing changes.
- **`hw-http-gateway --admin-bind` opens a page for administrators**: it shows the topics as a tree with the number of instruments that a user, a group or an unknown token sees, and changes rules, users, groups, members and tokens. It is off unless you name an address, needs `--access-file`, and lets in only the tokens of admins. See "The Page for Administrators" in `docs/05-adapters-and-ops.md`.
- **`hw-client-gateway --access-file`**: the gateway reads `access.toml` itself, decides each login at once without asking `hw-core`, and shows each user only what the rules allow, also while the file changes. The new close code 4014 means that access has changed and the client should connect again at once; `HighwaySocket` does. `/metrics` has `access_file_ok` and `access_changes_total`. Without the option it still accepts only tokens of users who see all market data.

### Gateways and clients

- **`hw-http-gateway` no longer serves private data (`PRIV.*`).** All its users share one login at `hw-core`, so it could not tell who may see which account. **If you read balances or positions over HTTP or in Google Sheets, connect to `hw-core` with a token of your own instead**, for example with `hw-client`.
- `hw-http-gateway`: when a new `hw-core` gives the number of one instrument to another, the old path no longer shows the values of the new one. The built-in page always has its field for a token.
- **`hw-client-gateway` is new**: it keeps a copy of the public data of `hw-core` and serves it to many clients over websockets, with limits against slow and faulty ones. Its protocol may still change. See "Websockets" in `docs/04-protocol-and-rbac.md` and "Production Operations" in `docs/05-adapters-and-ops.md`.
- **`HighwaySocket`** in `clients/web-ts/highwayClient.ts` is a client for it: it connects again by itself, subscribes again, and marks data that may be old.
- `hw-core`: a `LoginAck` ends with a number that changes with every start of the hub, and says whether the token is in the hub's list. A `BookDelta` carries the flags of its record, so a client can tell when a book is complete. Clients that do not know this are not affected. See `docs/04-protocol-and-rbac.md`.
- **`HighwayClient.ContributeOnEnter` in `clients/excel` refused numbers with decimals** (`#ERR: non-numeric value '13,75'`) on systems with a decimal comma. Numbers are now read the same way everywhere. A text must still have a decimal point.

### Account data

- **A position that was closed while its adapter was down no longer stays with its old size.** After a restart of `hw-adapter-moex-asts-priv` or `hw-adapter-moex-plaza2-priv`, `hw-core` marks their old holdings stale at once, and after a full load it sets those that the exchange no longer lists to 0 with the `DELETED` flag. Before, such a position looked live after a crash with a quick restart. **Replace `hw-core` and the adapters together**: with an old adapter the holdings only become stale. See "Holdings After a Restart" in `docs/05-adapters-and-ops.md`, also before you change the login or the tables of an adapter.
- The `DELETED` flag now also comes with the values that a client gets when it subscribes.
- `hw-core` also closes what is due and limits after a full load that does not have them any more. `hw-types`: `complete_load::DUE` and `complete_load::LIMITS` are new. An older `hw-core` leaves them stale.
- Both adapters publish the decimal places of private data in `AMT_DECIMALS` and `QTY_DECIMALS`. **An amount of money, a limit or a position with more places than that makes the holding stale. Before, it was rounded.** `POS_VM` is still rounded to 2 places. `hw-adapter-moex-asts-priv` takes `decimals` for every table.
- **Limits**: `hw-adapter-moex-plaza2-priv` publishes the trading limit as `LIMIT_<CURRENCY>`, and `hw-adapter-moex-asts-priv` can read limits from a table (`kind = "limit"`). `STATUS` says whether a limit is set.
- **`hw-adapter-hyperliquid-priv` is new**: balances and positions of a Hyperliquid account under `PRIV.<ENTITY>.<ACCOUNT>.*`, also those on the markets of builders (HIP-3). It is read only and needs the address, no key. Orders and fills are not published. See "Account Data of Hyperliquid" in `docs/05-adapters-and-ops.md`.

### Account data of MOEX

- **`hw-adapter-moex-asts-priv` needs a file that names the owner of every account, and its paths change** from `PRIV.<ENTITY>.<ACCOUNT_OF_THE_EXCHANGE>.*` to `PRIV.<OWNER>.<ACCOUNT>.*`. Before, all accounts of a login had one owner, and accounts that differed only in a special character other than `+` shared a path. **To upgrade:** write the file (`deploy/hw-adapter-moex-asts-priv.accounts.example.toml`), set `accounts` instead of `entity` in `[private]`, and give the new paths to the roles of `hw-core`. The program does not start with an old config. The old paths stay in `hw-core` as stale. Nothing is published of an account that is not in the file.
- **`hw-adapter-moex-asts-priv` publishes amounts that are due by day**, as `DUE_T0_RUB`, `DUE_T1_RUB` and so on, with the date in the new key `DUE_DATE` (121). Before, the example config put the date into the path, which used up new paths of `hw-core` every day. **To upgrade:** change such a table to `kind = "due"`, `date` and `type`, and set `trade_date`, see `deploy/hw-adapter-moex-asts-priv.example.toml`.
- `hw-adapter-moex-asts-priv`: in a table without key fields, several rows of one load with the same path are now stale, or added up with `sum = true`. Before, the last row was published without a word. The log names the key fields of every table after the login.
- `hw-adapter-moex-asts-priv`: after a load with a row that cannot be read, missing holdings are stale. Before they were deleted, although one of them could be that row.
- The example config of `hw-adapter-moex-asts-priv` calls the balance of securities `SETTLED`, no longer `T0`.
- **`hw-adapter-moex-plaza2-priv` needs a file that names the owner of every client code, and its paths change** from `PRIV.<ENTITY>.<CLIENT_CODE>.*` to `PRIV.<OWNER>.<ACCOUNT>.*`. Before, codes that differed only in the case of a letter shared a path, so one client could get the values of another. **To upgrade:** write the file (`deploy/moex-plaza2-priv.accounts.example.toml`), set `accounts` instead of `entity`, and give the new paths to the roles of `hw-core`. The program does not start with an old config. The old paths stay in `hw-core` as stale. Nothing is published of a code that is not in the file.
- `hw-adapter-moex-plaza2-priv`: if the exchange has several rows for one holding, it is stale and the log says so. Before, one of the rows was published without a word.

### Libraries

- `hw-publisher` is new. It is the publisher of the ASTS Bridge adapters, moved into a crate of its own so that other adapters can use it. `Publisher::is_loading` is new. `hw_adapter_moex_asts::publisher` still works.
- `hw-accounts` is new. It reads a file that says which client and account each code of an exchange belongs to, for logins that see many clients, and counts the codes that the file lacks.
- `hw-publisher`: `Absent::AreDeleted` has the field `complete`. `hw-lvc`: read the status of a `KvRecord` with `source_status`, because `status` now also holds whether the instrument is closed.
- `hw-gateway`: `RbacPolicy::from_config` returns a `Result` now, with the new `RbacConfigError`.
- `hw-gateway`: `GatewayServer::with_policy_updates` and `RbacPolicy::from_access` are new, and `RbacConfig` has the field `access_file`.

## 0.6.1

Fixes the time of live values in `hw-http-gateway`, which stood still in 0.6.0. **Upgrade if you use the HTTP gateway of 0.6.0.** The other programs did not change.

Only `hw-http-gateway` has to be replaced. It works with `hw-core` 0.6.0.

### HTTP gateway

- **Fixes a fault in 0.6.0: `as_of` of live instruments stood still.** It stayed at the time when the gateway got the first values, however often new ones came, so a limit on the age of a value refused live prices. It is the time of the last value again. The time of entry of contributed values was not affected.
- The fields `UPDATETIME` and `SEQ` now follow live updates too. They stood still in earlier versions as well.
- A message that an instrument is stale no longer gives its old values a new `as_of`.
- The built-in page shows the instruments as a tree that folds, such as `BINANCE` > `OPT` > `BTC-270326-50000-C`, with the number of instruments in every group. The filter opens the groups with matches.

## 0.6.0

Databento live data, options of Binance, a program to change the password of a login for the ASTS Bridge of MOEX, and many fixes for `hw-adapter-moex-fast`. The books of all Binance futures are there within about a minute after a start, if the network keeps up. The time of a contributed value is now the time it was entered. Upgrade if you use contributed values through the HTTP gateway, `hw-adapter-moex-fast` or a crypto adapter.

Why 0.6.0: `as_of` of the HTTP gateway has a new meaning, and a public function of `hw-crypto` changed.

**Not yet tried on real systems:** `hw-adapter-databento` and `hw-adapter-moex-fast` have never run on a live feed, and `hw-moex-asts-password` has not changed a real password.

### Upgrading

- Check every limit on the age of `as_of` in your programs. The value can now be much older than before, because it no longer starts over when the gateway or the adapter restarts.
- `hw-adapter-moex-fast`: add the new feeds from the example configs in `deploy/` to your own. Without them it works as before.
- Clients must not take `DECIMALS` for a constant.
- `--select` on linear or inverse contracts of Bybit can give more instruments than before. Leave room in `--max-instruments` and in the limits of `hw-core`.
- The wire format, the names of the keys and the snapshot files did not change.

### MOEX

Fixes for `hw-adapter-moex-fast`. It has still never run on a live feed.

- ASTS: when the last packets of a snapshot cycle were lost on both lines, a book in them was published as empty and stayed wrong. A book now counts as empty only after two cycles without it. `RESYNC_END` comes one cycle later than before.
- ASTS: the adapter now notices that MOEX's feed had already lost the trading system before the adapter started, and marks everything as `STALE`. This needs the snapshot lines.
- SPECTRA: a change of the books that MOEX splits over several messages is published only when its last message has arrived. Before, clients saw books in between that never existed.
- When the definition of an instrument gets another price precision, the adapter now takes it over: `DECIMALS` changes, and the book, the last price, the statistics and the limits are sent again. Before, the old precision stayed until a restart, and further digits were cut off. Clients must not take `DECIMALS` for a constant.
- The example configs have the feeds with statistics and indices: `MSR` and `MSS` for ASTS, `INDEX` and the snapshots of `FO-TRADES` for SPECTRA. They also have the `FUT-INFO` and `OPT-INFO` increments, without which changes of the trading status, limits and margins of derivatives arrived only with the next round of definitions. **Add these feeds to your own config** to get the data. `replay = true` is now also for channels that repeat statistics.
- ASTS: indices of the equities market are published, with their value as `LAST`.
- SPECTRA: the snapshots of `FO-TRADES` no longer publish the trades of the day again.
- SPECTRA: `HIGHLIMIT` and `LOWLIMIT` of options are those of the additional weekend session while MOEX sends them.

**Changing the first password of a login**, which the exchange demands before a new login is used. See "Changing the password of a MOEX login" in `docs/05-adapters-and-ops.md`.

- New program `hw-moex-asts-password` for the ASTS Bridge. It sends the change once and proves it by a login. It was tested with the real library and bridge program of the exchange up to the login, but has not changed a real password yet. The adapters still only read, and `hw-mtesrl` can send no other transaction.
- For Plaza2 the docs explain the exchange's own program. When a stream does not open, `hw-adapter-moex-plaza2` and `-priv` now say in the log that the first password may be the reason. When the router is not logged in, they say that instead of `not supported`.

### Databento

- **`hw-adapter-databento` connects to Databento**: definitions, order books (`mbo`, `mbp-10`, `mbp-1`, `cmbp-1` and others), trades, statistics and the trading status of any dataset. **It has never run on a live feed**, only against a made-up gateway in its tests. See "Databento" in `docs/05-adapters-and-ops.md`.
- `--replay` also plays DBN files of Databento and can be repeated for several files. JSON lines work as before, and the paths of CME instruments are the same.
- `hw-types`: `SourceId::DatabentoOpra` (14) and `SourceId::DatabentoOther` (15) are new.
- The adapter uses the crates `databento` 0.65 and `dbn` 0.74. Newer versions need a newer Rust than 1.91.1.

### Hub

- `hw-core` always ends on SIGINT and SIGTERM. Before, it ignored them if the program that started it had them blocked, because a program inherits that. Only SIGKILL ended it then, without a last snapshot.

### HTTP gateway

- **`as_of` of a contributed value is the time it was entered** (`ASOF`), in `/v1/lvc`, `/v1/catalog` and the built-in page. Before, a value entered days ago looked new after every restart of `hw-core`, `hw-adapter-contrib` or the gateway, because the stored values are sent again then. A limit on the age of a value now works.
- `as_of` of all other instruments is the time `hw-core` got the last value (`UPDATETIME`). Before, it was the time the gateway got it, so everything looked new after a restart of the gateway.
- `--api-token-file` reads the token from a file. With `--api-token` it is visible in the list of processes. An empty file and both options together are refused.

### Crypto

- **`hw-adapter-binance --product option` publishes the options of Binance**: order books, trades, mark prices, greeks, volatilities, strikes, expiry days, the status and 24-hour statistics, by name or by pattern. See "Options of Binance" in `docs/05-adapters-and-ops.md`.
- `hw-adapter-bybit --category option` published no best bid and offer with their sizes (`BID`, `OFFER`, `BIDDEPTH`, `OFFERDEPTH`). Bybit names these fields differently for options than for everything else. The order book was not affected.
- `hw-adapter-bybit` also publishes contracts in the state `PreLaunch`, by name and by pattern. Their `TRADINGSTATUS` is 17 once Bybit trades them continuously, and 21 before. **With `--select` on linear or inverse contracts you may get a few more instruments than before.**
- **A halt is known sooner** on Binance spot and Bybit, and a delisting on Hyperliquid: after about 10 seconds instead of up to 60. These exchanges tell of it only in their list of instruments, which the adapters now ask for every 10 seconds. New listings are found sooner too. See "What the lists cost" in `docs/05-adapters-and-ops.md` if several adapters share an address.
- `hw-adapter-binance --product spot` with an unknown or delisted symbol asked for the list of each symbol separately, every minute. It now asks for the whole list instead, with one request.
- `hw-crypto`: `Selected::watch_listings` takes `&mut self`, and `FAST_STATUS_INTERVAL` is new.
- **`hw-adapter-binance` has the order books of all USD-M and COIN-M futures soon after a start.** Before, it loaded about 90 a minute, so all 838 USD-M symbols took about 9 minutes. With `--book-depth` up to 20, which is the default, it now takes the best levels from the websocket, where every message has all of them. A lost message or a large move of the price no longer interrupts a book. With more than 20 levels, and on spot, nothing changes.
- `hw-crypto`: `LocalOrderBook::replace` is new.
- `hw-adapter-hyperliquid` opens a connection for every 50 coins. If one is lost, only its coins become stale.
- `hw-adapter-bitget` gives the values of its tickers the time of the exchange. Before, it was 0.

### Known problems

- `hw-adapter-binance` still loads about 90 order books a minute on spot, and on futures with a `--book-depth` above 20.
- `hw-adapter-bitget`: `OPENPOSITION` of coin futures is an amount of the coin, while trades and book sizes are in US dollars. Bitget sends it so.
- With all USD-M symbols, Binance can reset connections again and again on a poor network path. The symbols of such a connection are `STALE` until it is back. In a test over a VPN, 25 to 232 of 839 symbols were stale at a time. A small client of another kind lost as many connections beside it, so the adapter is not the cause. Check this on your own network before you use all symbols.
- The faster notice of a halt has not been seen with a real halt.

### Tested

On public feeds of the main networks:

- This version for about a minute, with all six crypto adapters on one `hw-core`: 100 options of Bybit, 177 coins of Hyperliquid, and one instrument each of Binance spot, Bybit, OKX, Bitget and Deribit had data. So had 46 of 100 options of Binance, whose quiet books load slowly, and the USD-M symbols as described above.
- Before the release, each change on its own: 838 of 839 USD-M symbols with a book within a minute, all 1568 options of Binance, and 250 coins of Hyperliquid on 5 connections.

The MOEX and Databento adapters were tested with made-up data only.

## 0.5.0

The six crypto adapters follow new listings and publish expiry dates, the trading status and 24-hour statistics. With many instruments they use several connections, so data no longer stops for all of them at once. Upgrade if you run a crypto adapter. **`hw-adapter-deribit` had no data at all for options with a decimal strike.**

Why 0.5.0: clients can get a `PathInfo` at any time, and public functions of `hw-crypto` changed.

See "Crypto Exchange Adapters" in `docs/05-adapters-and-ops.md` for the exact meaning of the new values and for what each exchange lacks.

### New values

All from `hw-adapter-binance`, `hw-adapter-bybit`, `hw-adapter-okx`, `hw-adapter-bitget`, `hw-adapter-deribit` and `hw-adapter-hyperliquid`, without a login:

- `LASTTRADEDATE`: the expiry day of dated futures and options, as `YYYYMMDD` in UTC.
- `TRADINGSTATUS`: 17 trading, 2 halted or restricted, 21 not yet trading, 18 over or no longer listed, 20 unknown. All six exchanges use these numbers in the same way. Changes come from the websocket where the exchange sends them, and from the list of instruments every 60 seconds.
- `OPEN24H`, `HIGH24H`, `LOW24H`, `VOL24H`, `VAL24H`: statistics of the last 24 hours. These are new keys (116 to 120), because `OPEN`, `HIGH`, `LOW`, `VOLTODAY` and `VALTODAY` belong to a trading day and start over with it.

### Instruments selected by pattern

All six crypto adapters have `--select`, for example `--select 'BTC*' --max-instruments 300`. They publish instruments that are listed while they run, and end the subscriptions of those that are delisted. Without `--select` nothing changes. See "Selecting by pattern" in `docs/05-adapters-and-ops.md`.

### Behaviour changes

- `hw-core`: a subscription also covers instruments that are registered after it. Before, `BYBIT.OPT.*` meant the instruments that existed at that moment, and a name that did not exist yet stayed without data until the client subscribed again. The client gets a `PathInfo` for each new instrument, which can now arrive at any time. The wire format did not change. See "Instruments that come later" in `docs/04-protocol-and-rbac.md`.

### Fixes

- `hw-adapter-deribit` published no prices, books or trades of options and combinations with a decimal strike, such as `XRP_USDC-28DEC26-2d65-C`. That was 631 of 4755 instruments. Deribit writes the point as a small `d`, and the adapter asked for it with a capital, which Deribit ignores without an error.
- `hw-adapter-deribit` with more than about 160 instruments could send more subscriptions at once than Deribit allows. It now puts 500 channels into a request instead of 50, and spreads the instruments over up to 8 connections. If one is lost, only its instruments become stale.
- `hw-adapter-bybit` had all symbols on one connection, which with 943 linear symbols was more than Bybit allows, and it was sometimes closed. The adapter now opens a connection for every 100 symbols. If one is lost, only its symbols become stale. There is no limit of 666 options for one adapter any more, so new strikes have room.
- `hw-adapter-bitget` had all symbols on one connection. Bitget closed it every few minutes with 333 futures, and refused some of the requests, so some symbols stayed without data. The adapter now opens a connection for every 16 symbols, which is what Bitget advises. If one is lost, only its symbols become stale. One adapter takes up to 1600 symbols.
- `hw-adapter-okx` had all instruments on one connection, which OKX closed again and again on a busy computer. The adapter now opens a connection for every 100 instruments. If one is lost, only its instruments become stale.
- `hw-adapter-bybit --category option` published no trades. Bybit sends the trades of options by coin, and the adapter asked for them by option.
- `hw-adapter-binance`: a perpetual that is being delisted (`PERPETUAL_DELIVERING`) is no longer published as a dated future.
- `hw-adapter-okx` asks again for a subscription that OKX has refused. OKX announces a new option a few seconds before its order books know it, and refused the books and trades of two of six new options in a test. They had no prices until the connection was lost and made again.
- `hw-adapter-okx` no longer logs hundreds of warnings when options expire. OKX had already ended their subscriptions and answered each request to end them with an error.

### Upgrading

- Upgrade `hw-core`, `hw-tap` and the clients together with the adapters. Older ones do not know the names of the new keys.
- A client of your own that reads the wire format must accept a `PathInfo` at any time, not only after a `Subscribe`.
- Before you use `--select`, choose `instrument_capacity` and `max_books` of `hw-core` with room to spare. Every new listing takes a number for good.
- The adapters open more connections than before. If several run behind one address, compare their number with the limits in `docs/05-adapters-and-ops.md`.
- The snapshot files did not change.

### Library changes

- `hw-crypto`: `run_feed` has a third parameter, the receiver of the listed statuses, and `Listed` has the field `status`. New are the module `status`, `CryptoShmPublisher::emit_listed`, `emit_statuses` and `retire`, and the module `selection` with `run_selecting_feed` for instruments that come and go.
- `hw-crypto`: the module `groups` with `Groups` and `GroupedFeed`, for instruments that are spread over several connections. `ManagedWsConfig` has the field `pace` with the new `ConnectPace`, for an exchange that takes only a few new connections in a second.
- `reqwest` is built with `gzip`, because the lists of the exchanges have several megabytes.
- `hw-types`: the five new keys. 7 of the 128 places for keys are left.

### Tested

On public feeds of the main networks, with 26 instruments: spot, perpetuals, dated futures and options where the exchange has them. Expiry dates, statistics and the starting status agree with the exchanges.

With `--select`: 60 symbols each on the spot and USD-M markets of Binance and 30 on COIN-M, 943 linear symbols, 1520 options and 60 spot symbols on Bybit, 250 coins on Hyperliquid, 31 spot symbols and all 927 USDT futures on Bitget, all 4754 instruments on Deribit, 1482 options, all 573 swaps and 50 spot pairs on OKX.

New listings and expiries, for four hours over the daily expiry at 08:00 UTC, with the BTC instruments of Deribit and the BTC options of OKX and Bybit: 59 new instruments were published and came online. 10 of them were new strikes of expiries that were listed already, on OKX and Bybit. 191 instruments that expired or were removed got the status 18 and became stale. Most new ones were online within 75 seconds. Two options on OKX needed almost ten minutes, because OKX first refused their subscriptions. That is fixed, and the fix has only been tested with the recorded error message. Changes of the status were seen too: status 2 during the daily settlement of Deribit, and the start of trading on OKX and Bybit. This test ran before the instruments were spread over several connections.

**Not seen live:** new listings on Binance, Bitget and Hyperliquid, and a halt other than the daily settlement of Deribit. They are tested with made-up messages only. The documentation of Bitget does not show the symbol in the messages about a change of the status. If it is missing, the change comes with the next list, up to 60 seconds later.

### Known problems

- Bybit contracts in the state `PreLaunch` cannot be configured, because they are not in the list that the adapter asks for.
- `hw-adapter-binance` loads about 90 order books a minute, so all 839 USD-M symbols need about 9 minutes after a start.
- `hw-adapter-hyperliquid` still has all its coins on one connection.
- `hw-adapter-bitget`: `OPENPOSITION` of coin futures is an amount of the coin, while trades and book sizes are in US dollars.

## 0.4.0

Fixes wrong prices, missing data and undetected gaps in the exchange adapters, marks values as stale when an exchange connection is lost, and adds adapters for the Moscow Exchange (MOEX). Upgrade if you run an exchange adapter, `hw-core` or `hw-adapter-contrib`. **`hw-adapter-okx` must be upgraded before OKX closes port 8443**, which earlier versions use.

Why 0.4.0: some published values and paths have another scale, meaning or name than before, and one public function changed (see Behaviour changes).

### New programs

**None of the MOEX programs has run against the exchange.** They were tested with packets and stand-in libraries made for the tests. They cannot send orders. See `docs/05-adapters-and-ops.md`.

- `hw-adapter-moex-fast`: instruments, books and trades from the FAST multicast (equities, currency, derivatives), with recovery from the snapshot channels. If a channel is silent for `silence_timeout_sec` (75 by default), every instrument is marked `STALE`. (#40, #51)
- `hw-adapter-moex-asts` (instruments, statistics, trading status, order books) and `hw-adapter-moex-asts-priv` (cash and positions) for the ASTS Bridge, with the library wrapper `hw-mtesrl`. (#42)
- `hw-adapter-moex-plaza2` and `hw-adapter-moex-plaza2-priv` for futures and options over Plaza2 (CGate), with the crates `hw-cgate` and `hw-plaza2`. They read the schemes 9.6, 9.9 and 9.12. (#43, #50)

The client libraries of the exchange are loaded at run time and are not included.

### Fixes

**Values stayed `ONLINE` when an exchange connection was lost** (#51)
- `hw-adapter-binance`, `hw-adapter-bybit`, `hw-adapter-okx`, `hw-adapter-bitget`, `hw-adapter-deribit` and `hw-adapter-hyperliquid` now mark the instruments of a lost websocket `STALE`. An instrument is `ONLINE` again once its order book has arrived.
- `hw-core` marks all instruments of an adapter that stops, also those with another source id than its ring, such as Deribit spot.
- Subscribers of `SRC_STATUS` get every change of it. Before, it came only with a snapshot.

**OKX, Bybit, Bitget and Deribit**
- **OKX options had wrong prices**: 0.0013 was sent as 0, because the adapter could not get their decimal places and used 2. (#45)
- `hw-adapter-okx` connects to port 443. (#47)
- `hw-adapter-okx`: the index price of `BTC-USD` no longer reaches instruments on `BTC-USDT`. Futures such as `BTC-USD_UM-270129` now have an index price. (#47)
- OKX spot and swaps no longer have `OPTIONTYPE`. They were marked as put options. (#45)
- `hw-adapter-bitget` notices a missing order book update and loads the book again. Bitget no longer sends the checksum that was used for this, but the number of the previous update. (#47)
- Bitget instruments have `MINSTEP` and `LOTSIZE`. (#45)
- Bybit options have `MARK_IV`, `BID_IV` and `ASK_IV`. Options on other coins than BTC have `STRIKE`, `OPTIONTYPE`, `MINSTEP` and `LOTSIZE`, and `DECIMALS` for the finer step of cheap options. (#45)
- After a gap in one order book, OKX, Bitget and Deribit send `RESYNC_END` and `ONLINE` once it is whole again. (#45)
- OKX futures of the X-Perp kind have a funding rate. (#51)
- Bitget `demo`, the default, sent live prices. It now uses the demo market. Bybit `demo` could not connect. It now gets the live market data, because Bybit has none for the demo. (#51)
- Bybit: one symbol that the exchange no longer knows took up to 15 others with it. (#51)

**Binance** (#38, #51)
- Order books lost levels when the price moved away from the 100 levels loaded at the start. Now 1000 are loaded, and the book is loaded again before levels are missing.
- Long lists of symbols never connected. Now the adapter opens one connection for every 25 symbols, and two for `usdm`. If one is lost, only its symbols are stale. Loading the books takes a minute for about 90 of them.
- USD-M futures on the main network got no trades, last prices and mark prices, because Binance moved them to another address.
- Futures order books on the main network were loaded again and again, up to several times per second.
- The decimal places of spot symbols were a guess: PEPEUSDT at 0.00000392 would be sent as 0.

**Hyperliquid** (#36, #51)
- A side of the best quote that is gone kept its last value. It is now 0.
- Spot and HIP-3 coins had prices with 2 decimals: PURR/USDC at 0.072366 was sent as 0.07. Every coin did if the exchange did not answer at the start.

**Records that found the ring full** were lost, and a book could stay wrong until the next snapshot. The crypto adapters now keep up to 65,536 records and send them later in order. If that is not enough, they start over once `hw-core` reads again.

**`hw-core` and the client gateway**
- When one side of a book became empty, `BID` or `OFFER` and its size kept their last value. They are now 0. (#32)
- `BID` or `OFFER` could be 0 for a moment in the middle of a large book update, although that side was not empty. (#39)
- `SIGTERM` and Ctrl+C save a snapshot before `hw-core` ends. The values since the last timed snapshot were lost.
- If its port is in use or the gateway fails, `hw-core` ends with an error. It kept running without serving clients. A second `hw-core` on the same port no longer takes the rings of the first.
- A damaged `lvc.snap` no longer replaces the registry.
- `Unsubscribe` works. It was ignored.
- Starting values that find no room in the queue of a client follow later. They were skipped without a notice.
- A signal that interrupts the gateway's poll no longer ends the gateway.

**`hw-http-gateway`**
- It listened on all interfaces without a token and let every web page read and contribute values. See Behaviour changes for the new defaults.
- `connected` becomes `false` if `hw-core` is silent for 5 seconds. The explorer page has a field for the token.

**`hw-adapter-contrib`**
- `GET /v1/lvc` divided every value by 10,000, which is wrong for prices, amounts, quantities and times. (#34)
- A request body that came in a second packet was refused, and requests over 16 KiB were cut off. The limit is now 64 KiB. (#33)
- A client that did not read its answer blocked the adapter, and `hw-core` marked its values stale. (#33)
- Error answers could be invalid JSON. (#33)
- The file store forces its data to disk, so a power loss no longer damages the file. A Redis host that does not answer stops a request after a second instead of blocking the adapter.
- One stored value with an invalid path no longer keeps the others from being sent again. It is left out with a warning.

**`hw-fast`**
- `RecoveryStateMachine` no longer reports success if its buffer was too small and packets are missing. It waits for a newer snapshot.
- Integers over 64 bits are errors. They lost their high bits.
- `get_scaled_px` is right for scales above 10^12.
- A template file in which a field has an operator that FAST does not allow for its type is refused.

**`hw-adapter-databento`**, which still only plays files: a missing price is no longer sent as a huge number, trades are sent as trades, and instruments have the board and class of their dataset.

**Tools**
- `hw-tap | head` no longer crashes. (#30)
- `hw-eod-marks` escapes instrument paths for QuestDB, and no longer prints the login of ClickHouse when an insert fails. (#31)

### Behaviour changes

- **Deribit volatility:** `MARK_IV`, `BID_IV` and `ASK_IV` are fractions, as from OKX and Bybit: 0.7876 instead of 78.76. Clients that divide them by 100 must stop doing so. (#45)
- **OKX funding time:** `NEXT_FUNDING_TS` is the next funding. It was the one after that. (#51)
- **OKX option greeks:** `DELTA`, `GAMMA`, `VEGA` and `THETA` are in dollars, as from Deribit and Bybit. They were in the coin. (#51)
- **Paths of symbols with other letters than A to Z:** these letters become `U` and their Unicode number, for example `U5E01`. They were left out, so different instruments could share one path. (#51)
- **Class of dated futures:** futures with an end date on Binance, Bybit and Bitget have the class `Future`, not `Perpetual`. (#51)
- **Status:** a `Status` frame about one instrument goes only to the sessions that subscribe to it. The flag `STALE` of a `KvBatch` is set for stale values, so the HTTP gateway reports them as stale. (#51)
- **Too many symbols:** `hw-adapter-bitget` with more than 333 symbols and `hw-adapter-hyperliquid` with more than 250 coins end with an error. Before, the rest was left out. (#51)
- **Library `hw-crypto`:** `CryptoShmPublisher::from_shm` starts with stale instruments. Call `connected()`, `connection_lost()` or `offline()`. `heartbeat()` needs `&mut self`. (#51)
- **Empty book sides:** the price and the size are 0. The size is the marker, because 0 can be a real price. A formula such as `(BID + OFFER) / 2` must check the size first. (#32)
- **`GET /v1/lvc` of `hw-adapter-contrib`:** clients that corrected the wrong scale themselves must stop doing so. (#34)
- The OKX, Bybit, Bitget, Deribit, Binance and Hyperliquid adapters no longer guess decimal places. If the exchange does not answer, they ask again after 1, 2, 4 and up to 30 seconds and publish nothing until then. An instrument that is not listed is left out with a warning. If none is listed, the adapter ends with an error.

- **`hw-http-gateway`** listens on `127.0.0.1:7490` and refuses other web pages than its own. Use `--http-bind`, always with `--api-token`, and `--allow-origin` if you need more.
- **`hw-core` without its port** ends instead of running on. A service manager that restarts it will try again.
- **Mixed book subscriptions:** a session that asks for a whole book and for its top levels gets the whole book.
- **Library `hw-contrib`:** `replay_all` and `reattach` return `Replay`, with the numbers of sent and skipped values.
- **Library `hw-crypto`:** `must_start_over` replaces `hub_restarted`. It is also true after records were lost.

### New functions

- `hw-client`: `unsubscribe`. `hw-proto`: `encode_unsubscribe`.
- `hw-gateway`: `run_on` serves on a listener that is already open.
- `hw-ring`: `ShmSpscProducer::has_room`.
- `hw-fast`: `scale_decimal`, and the tail operator, delta on strings and all operators on byte vectors.
- `hw-types`: `KEY_LOTDIVIDER`, for lots that are not whole numbers.

In `hw-crypto` (#46, #51):

- `Feed`, `run_feed` and `replay` run the part of an adapter that is the same for every exchange.
- `listed` and `get_json` read the instrument lists of exchanges, `fields` their JSON fields.
- `CryptoShmPublisher::begin_resync`, `book_loaded` and `forget_resyncs` tell clients about the reload of a book.
- `CryptoShmPublisher::connected_for` and `connection_lost_for` do the same as `connected` and `connection_lost` for some of the instruments.
- `CryptoShmPublisher::flush` waits until the kept records are in the ring.

### Upgrading

1. Check your clients against the behaviour changes. Search them for paths of symbols with other letters than A to Z.
2. Allow `hw-adapter-okx` to connect to port 443 of `ws.okx.com` and `wspap.okx.com`.
3. Stop the exchange adapters and `hw-core`. **Move `lvc.snap` and `registry.snap` out of its `snapshot_dir`**, then start the new `hw-core`. Some instruments have other `DECIMALS`, `QTY_DECIMALS`, classes or paths than before, and an old `LAST` would be shown with the new ones. Contributed values come back from `hw-adapter-contrib`, which sends its stored values again.
4. Start the new adapters, and the new `hw-adapter-contrib`.
5. If other computers use `hw-http-gateway`, start it with `--http-bind` and `--api-token`.

The wire format, the shared memory layout and the format of the snapshot files did not change.

The archives of the release contain `hw-core`, `hw-tap`, `hw-adapter-sim`, `hw-adapter-contrib` and the C library. Build the exchange adapters from the source.

**Tested live** on public feeds: 450 Binance USD-M symbols for five minutes without a lost connection, on a fast line. Binance closes connections that take their data too slowly, and 450 symbols need about 0.5 MB/s.

**Not tested:** the MOEX programs against the exchange, a real gap on Bitget, Bitget coin futures, and long runs of the exchange adapters.

### Known problems

This list replaces those of the earlier versions.

- The exchange adapters read public data only: no own orders, fills, positions or balances. They do not notice instruments that are listed while they run, and publish no trading status, expiry dates or 24-hour statistics. There are no Binance options.
- Trades of the exchange adapters are lost if the ring stays full for more than 65,536 records.
- `hw-adapter-databento` cannot connect to Databento. `--replay` reads a simple JSON format of its own, not files of Databento.
- `hw-adapter-moex-fast`: an outage of the exchange that began before the adapter started is not noticed. The full order log of derivatives is not supported.
- `hw-adapter-moex-asts`: no trading schedule. An unreadable board status is only logged.
- `hw-adapter-moex-asts-priv`: money of the type `ftFloat` in the tables of positions stays stale.
- `hw-adapter-moex-plaza2`: `SETTLEPRICE` is not published. Trades made while the connection is lost are missing. The unit of `VOLAT` is not documented.
- `hw-adapter-moex-plaza2-priv`: no own orders and trades. `CASH_OPEN` includes pledges.
- `throttle_ms` applies to the whole session.
- Nothing enforces one producer and one consumer per ring.

### Licence

The licences are still MIT or Apache-2.0. `LICENSE-APACHE` now has the full text. New are `DISCLAIMER.md` and `NOTICE`: what the project does not cover, in particular the software and market data of exchanges. (#41)

### Pull requests

- #30, #31, #33, #35, #37, #46, #48: `hw-tap`, `hw-eod-marks` and the adapters brought to the coding standard, with tests
- #32 `hw-lvc`: empty book sides
- #34 `hw-adapter-contrib`: scale of `GET /v1/lvc`
- #36 `hw-adapter-hyperliquid`: decimal places of every coin
- #38 `hw-adapter-binance`: trades, whole books and right decimals on the main network
- #39 `hw-lvc`: empty side in the middle of an update
- #40 `hw-adapter-moex-fast`
- #41, #44 Disclaimer, notice, and documentation of the ASTS Bridge programs
- #42 MOEX ASTS Bridge adapters
- #43 MOEX Plaza2 adapters
- #45 OKX, Bybit, Bitget and Deribit: instrument lists
- #47 OKX port and index prices, Bitget gaps
- #50 `hw-plaza2`: scheme 9.12
- #51 Stale values after a lost connection, and books, values and subscriptions of the crypto adapters

## 0.3.2

Adds a packet sequencer to the FAST library and fixes two faults in contributed values. Upgrade if you use `hw-contrib` or `hw-adapter-contrib`, or if you read redundant FAST lines. `hw-core`, `hw-tap`, the gateways, the clients and the exchange adapters have no changes besides the version number.

### New functions

All in `hw-fast` (#27):

- `FeedSequencer`: puts the packets of two redundant lines into one order. `FeedArbitrator` reports a gap at once, so a packet that then comes on the slower line is dropped as a duplicate, and a loss on one line becomes a loss on both. `FeedSequencer` first waits for the other line, by default up to 5 ms or 1024 packets. It also notices when the sender starts its numbers again.
- `FastDecoder::reset_with_template` and `FastDecoder::last_template`: for senders that leave out the template id when it is the same as in the datagram before. Such a datagram gave `UnknownTemplate(0)`.

`FeedArbitrator`, `RecoveryStateMachine` and `FastDecoder::reset` work as before.

### Fixes

All in `hw-contrib` (#28):

- **A value that could not be stored was still served.** If the file store could not write its file, the caller got an error, but later reads returned the value. The store now goes back to the previous value.
- **A full ring refused a value at once**, so sending all stored values again could fail although `hw-core` was reading. Each record now gets up to 100 ms for `hw-core` to make room.

### Behaviour changes

Nothing in the public API was removed or changed. One result differs:

- `contribute`, `replay_all` and `reattach` in `hw-contrib` can block for up to 100 ms per record while the ring is full. If `hw-core` does not read at all, they return the error after the first 100 ms.

### Upgrading

Upgrade and restart `hw-adapter-contrib`. `hw-core` 0.3.0 and later can stay. To use `FeedSequencer`, replace `FeedArbitrator` in your own adapter; `docs/05-adapters-and-ops.md` describes both.

**Not tested:** `FeedSequencer` on a live feed. The 5 ms are an estimate, not a measured delay between two lines, and the cost of holding packets was not measured. The Redis store of `hw-contrib` did not change and was not run against a server.

### Known problems

- The file store of `hw-contrib` does not force its data to disk, so a power loss can lose or damage the file.
- The Redis store of `hw-contrib` has no time limits. If the Redis host stops answering, `hw-adapter-contrib` hangs.
- One stored value with an invalid path stops `replay_all`. This needs a store that was edited by hand.
- The known problems listed under 0.3.1 remain.

### Pull requests

- #27 `hw-fast`: `FeedSequencer`, and the template id of the datagram before
- #28 `hw-contrib`: brought to the coding standard, with tests

## 0.3.1

Fixes the FAST decoder and order books from the exchange adapters. Upgrade if you use `hw-fast`, `hw-crypto` or one of the exchange adapters. `hw-core`, `hw-tap`, the gateways and the clients have no changes besides the version number.

### Fixes

**FAST decoder (`hw-fast`)**, all #24
- **Messages with a sequence could be read wrongly from its first item on.** The decoder read a presence map in front of every item. FAST has one there only if a field of the item needs it. Groups had the same fault.
- Unicode strings were read as ASCII with stop bits. They are UTF-8 with a length.
- Constant fields: an optional one uses a bit of the presence map, a mandatory one does not.
- The length of an optional sequence can be absent.
- A copy field after an absent value could repeat an older value. It is now absent.
- One operator for a whole decimal, and the increment operator on `int32` and `int64`, now work.

**Exchange adapters (`hw-crypto`)**, all #25
- **Order book levels could be missing in `hw-core`.** When one update deleted several visible levels, only one of the levels that moved up was sent. The others stayed missing until they changed or a new snapshot came.
- If the ring to `hw-core` was full, the registration of an instrument was never sent again, and a value not until it changed. Both are now sent with the next record of the instrument.
- `1e2147483647` was read as 0 and is now refused. A step size with 256 or more decimals gave a wrong number of decimals.
- A ping interval of zero no longer panics.

### Behaviour changes

Nothing in the public API was removed or changed. These results differ:

- `hw-fast` returns `FastError::Truncated` for a sequence that announces more items than there are bytes left. This also refuses a sequence whose items hold only constants, because such items take no bytes.
- An update from an exchange adapter that deletes several levels can produce more book operations than before.
- The exchange adapters send nothing for an instrument whose path is empty or too long. `hw-core` ignored those records already. A full ring is now logged.

### Upgrading

Upgrade and restart the exchange adapters. `hw-core` 0.3.0 can stay. If you worked around the old FAST decoder, for example with a presence map byte in your own test messages, remove that.

**Not tested:** the FAST decoder on a live feed, and FAST sequences without presence maps against recorded messages. Those were tested with messages written from the rules. The presence map rule comes from quotes of the FAST 1.1 specification, not from its full text. The exchange adapters ran against test and demo exchanges only.

### Known problems

- Book updates and trades of the exchange adapters that find the ring full are still lost. A lost book update can leave the book wrong until the next snapshot.
- `hw-fast` does not support the tail operator, operators on byte vectors, or delta on strings.
- The known problems listed under 0.3.0 remain.

### Pull requests

- #24 `hw-fast`: presence maps and absent values as in FAST 1.1
- #25 `hw-crypto`: brought to the coding standard, with tests

## 0.3.0

Fixes data reaching the wrong instruments. Upgrade if you run `hw-core`. **Upgrade the adapters first, then `hw-core`** (see Upgrading).

Why 0.3.0: no public function was removed or changed, but adapters now have a new duty. An adapter that does not follow it stops delivering data when `hw-core` restarts.

### Fixes

- **After a restart of `hw-core`, a running adapter could write to the wrong instruments.** `hw-core` reused the ring file, so the adapter kept sending ids that the new process did not know, and those were taken as other instruments. In a test, prices of one simulated instrument were published under another. Every start now makes a new ring file, and the adapters notice it and start over by themselves. (#22)
- **An instrument that `hw-core` refused could overwrite another one.** This happened when its path was invalid or the registry was full. Its records are now ignored, with a warning. (#21)
- An adapter could make `hw-core` allocate up to 16 GB by registering a very large id. Ids must now be below 16,777,216. (#21)
- Adapters no longer see a half-written ring file while `hw-core` starts. (#22)

### New functions

- `hw_ring::ShmSpscProducer::ring_replaced`: whether `hw-core` has made a new ring at this path
- `hw_crypto::CryptoShmPublisher::hub_restarted` and `hw_contrib::ContribPublisher::hub_restarted`: the same for the publishers
- `hw_contrib::ContribPublisher::reattach`: switch to the new ring and send every stored value again

### Behaviour changes

- The exchange adapters, `hw-adapter-contrib` and `hw-adapter-sim` start over when `hw-core` restarts. The exchange adapters connect to the exchange again to get complete order books.
- If an adapter registers an id again with a path that is refused, the id no longer keeps its earlier instrument.
- `hw-core` must be allowed to create and rename files in the ring directory. A new ring file keeps the group and mode of the old one.

### Upgrading

1. **Your own adapters:** check `ring_replaced()` after each heartbeat. When it returns `true`, open the ring again, register every instrument again and send all current values and complete books. The adapter guide (`docs/05-adapters-and-ops.md`) has the steps. Without this check, restart the adapter after every restart of `hw-core`.
2. Upgrade and restart the adapters.
3. Upgrade and restart `hw-core`. Adapters on 0.3.0 connect to it by themselves.

What happens to a running adapter when `hw-core` restarts (two simulators, macOS):

| `hw-core` after the restart | Adapters on 0.2.1 | Adapters on 0.3.0 |
|---|---|---|
| 0.3.0 | no data until the adapter restarts | recover by themselves |
| 0.2.1 | data on wrong instruments | data on wrong instruments |

So if you go back to `hw-core` 0.2.1, restart every adapter right after it.

Clients can be upgraded at any time. The wire format, the shared memory layout, the snapshot files and the configuration did not change, and `hw-tap` 0.2.1 and 0.3.0 gave the same results.

**Not tested:** restarts on Linux with real adapters (only the automatic tests ran there), and speed on x86-64. On Apple Silicon there was no measurable difference. The new check works on Unix only.

### Known problems

- If the client gateway fails, for example because its port is in use, `hw-core` logs a warning and keeps running without serving clients.
- The known problems listed under 0.2.0 remain, except that `hw-core` no longer resets a ring file that adapters have open.

### Pull requests

- #21 `hw-core`: brought to the coding standard, with tests
- #22 New ring file for each start of `hw-core`

## 0.2.1

Fixes for the Rust, C and Excel clients. Upgrade if you use any of them. `hw-core`, the gateways and the adapters have no changes besides the version number.

### Fixes

**Excel and .NET client**
- **Closing the client could crash the program, and with it Excel.** `Dispose` freed the connection while another thread could still be using it. (#19)
- **Excel could freeze while the server was quiet.** This is the lock problem described under the C library, which this client uses. (#18)

**C library**
- **A thread that polled in a loop could keep other threads waiting for a very long time.** Callers of a handle now take turns. While another thread polled a quiet server, `hw_get_book_field` took a median of 8.5 seconds and at worst 57 seconds. It now takes 45 ms, and 59 ms at worst (macOS, 20 calls; not measured on Linux or Windows). (#18)
- `hw_get_book_field` could stop the program on some paths with non-ASCII characters, for example `a€.X`. (#17)
- `hw_subscribe` returned a negative number, which means an error, if the server reported more than 2,147,483,647 instruments. It now returns 2,147,483,647. (#18)

**Rust client** (all #17). The first and the last three also affect the C library.
- `book_by_path` and `get_book_field` panicked on the paths described above.
- `fetch_snapshot` panicked on a very long `timeout` such as `Duration::MAX`, and left the connection with a 200 ms read timeout. It now restores the caller's.
- The bid/offer middle overflowed for prices near the `i64` limit.
- `subscribe` never returned if the server kept sending other messages but no ack. It now fails with `ClientError::Timeout` after 5 seconds.
- `connect` reported a rejected login if any other message arrived before the login answer. It now keeps that message and waits for the answer.
- A read interrupted by a signal was returned as an error.

### Behaviour changes

Nothing in the public API, the C header or the wire format was removed or changed. These results differ:

- `subscribe` can now time out if more than 5 seconds of unread messages are queued before its ack.
- A server that sends other messages but never answers the login now causes a timeout after about 5 seconds, not an immediate `LoginRejected`.
- `connect` fails if the socket options cannot be set.
- `SnapshotRow::trade_session_date` returns `None` for a value above `u32::MAX`, not a wrong date.
- Closing the Excel client while a `Subscribe` waits for the server closes the connection when that call returns, up to about 5 seconds later.

### Upgrading

Replace the native library and `HighwayClient.cs` together. Each also works with the 0.2.0 version of the other, but then only its own fixes apply. The release files contain no Windows library: build it with `cargo build --release -p hw-client-c`.

Clients and servers can be upgraded in any order. The 0.2.0 and 0.2.1 C libraries both received values and complete order books from a 0.2.0 and a 0.2.1 `hw-core` (macOS, open mode). They also gave the same results for 6,000 random server streams.

`hw_poll_next` takes about 7 to 11 ns longer than before, on a base of about 120 ns (Apple Silicon). Not measured on x86-64.

**Not tested:** the Excel client in Excel, on Windows or on .NET 8. It was tested on macOS with .NET 10.

The known problems listed under 0.2.0 remain.

### Pull requests

- #17 `hw-client`, #18 `hw-client-c`: brought to the coding standard, with tests against faulty servers
- #19 Excel client closing

## 0.2.0

A security and correctness release. Upgrade if you run `hw-core` where untrusted clients can connect, or decode FAST from a network feed.

Why 0.2.0: `hw_ring::SeqLock<T>` now needs `T: bytemuck::Pod` instead of `T: Copy`, which can break code that compiled against 0.1.0. Some behaviour changes on purpose too, above all the login requirement. Under semver, a breaking change in a 0.x library raises the middle number.

### Security and crash fixes

Release builds of this workspace abort on a panic, so each crash below stops the whole process.

- **Malformed FAST packets could crash the decoder.** A byte vector length near 2^64 or a huge sequence count caused a panic or a very large allocation. Both now return an error. (#11)
- **A malformed request could stop `hw-http-gateway`,** with or without a token. This program is new since 0.1.0, so only builds from `main` had the crash. (#15)
- **A client that did not read its output could use unbounded gateway memory.** Its queue is now limited, and the client is disconnected if it goes over. (#14)
- **The gateway served clients that were not logged in.** It never checked the result of a login, so a client that skipped it or was rejected could still subscribe. `PRIV.*` paths were already refused without a login; `PRIVATE.*` paths were not. (#13)
- **A `Subscribe` pattern with certain non-ASCII characters could stop the gateway,** and with it `hw-core`, without a login. (#12)
- **A damaged shared-memory ring header could cause access outside the mapping.** Opening such a file now fails. (#4)
- **`SeqLock` and `BroadcastRing` had a data race** when a read overlapped a write, which is undefined behaviour in Rust. No wrong value is known to have come from it. (#7)
- `is_private_path` no longer panics on some non-ASCII paths. (#8)

### New

- `hw-http-gateway`: last values and the catalog over HTTP/JSON, a contribution endpoint and a web explorer.
- A Google Sheets client and a Windows explorer for Excel. Contributions from Excel.
- `GET /v1/lvc` in `hw-adapter-contrib`.
- `hw-types`: a `num` module with checked number conversions, and `as_u8()` or `as_u16()` on the wire enums.

### Upgrade steps

**Clients of the TCP gateway**
1. Send `Login` before `Subscribe`, also in open mode, where any token is accepted. Otherwise the answer is a `SubAck` with 0 instruments and no data follows. The Rust, C, .NET and `hw-tap` clients already do this.
2. Read your output. A client that lets more than 2 MB plus 76 bytes per instrument of capacity pile up is disconnected. While 1 MB is queued, its further requests wait.
3. A rejected login now ends the session's subscriptions, and so does a second login for paths it has no rights to.

**Rust code**
1. Use `SeqLock<T>` only with a `T` that is `bytemuck::Pod` and whose size is a multiple of 8 bytes. Nothing else in the public API was removed or changed.
2. Expect stricter results from `hw-fast`:

| Input | 0.1.0 | 0.2.0 |
|---|---|---|
| Byte vector length near 2^64 | panic | `Truncated` |
| Huge sequence count | panic or a very large allocation | `Truncated` |
| Template id above `u32` | cut down, could match another template | `UnknownTemplate(u32::MAX)` |
| Decimal exponent outside `i8` | wrapped, so 254 became -2 | `Truncated` |
| Presence map longer than 64 bits | first bits lost | all bits read |
| `get_decimal` on an unsigned value above `i64::MAX` | negative number | `None` |
| Templates nested more than 16 deep | accepted | `Malformed` |

3. `hw-proto` cuts a token, client name, pattern or path over 65,535 bytes at the last whole character. Before, the frame was malformed.

**Users of `hw-http-gateway` built from `main`**
1. Send the token exactly, as `Authorization: Bearer <token>`, as the bare header value, or as `?token=`. Before, any `Authorization` value containing the token was accepted.
2. Send `Content-Length` with every `POST`. Without it, or with a chunked body, the answer is 411.
3. Keep a request under 32 KiB (else 413) and send it within 10 seconds (else 408). A response must be read within 30 seconds, and at most 256 connections are served at once.

### Running 0.1.0 and 0.2.0 together

The wire format, shared-memory layout, snapshot files and C header are unchanged, so programs can be upgraded one at a time and in any order.

| Combination | Result |
|---|---|
| 0.1.0 client with a 0.2.0 gateway | Works, if it logs in. Tested with `hw-tap` and the C library |
| 0.2.0 client with a 0.1.0 gateway | Works. Tested with `hw-tap`, the C library and `hw-http-gateway` |
| 0.1.0 adapter with a 0.2.0 `hw-core` on one ring, and the reverse | Works. Tested with `hw-adapter-sim` |
| 0.1.0 snapshot with a 0.2.0 `hw-core`, and the reverse | Works. Both versions restore the same values and write identical files |

Tested on macOS (Apple Silicon) with release builds in open mode. In each of the four pairings of `hw-core` and adapter, a 0.1.0 and a 0.2.0 `hw-tap` received the same content for all of the more than 43,000 updates they shared.

**Not tested:** mixed versions on Linux, with access rules (`rbac`) on, with the exchange adapters, with order books read through the C library, or with the .NET, Excel, Google Sheets and TypeScript clients.

### Speed on x86-64

0.1.0 against `main` just before #15, which only changed `hw-http-gateway`. Median of 9 runs on GitHub Linux runners: AMD EPYC 7763 and Intel Xeon 6975P-C. Measuring 0.1.0 twice differed by under 1% in most rows. It reached 7.5% for "shm between two threads", 9.7% for "broadcast between two threads", 7.6% for "encode book snapshot" and 9.4% for "decode i64", all on Intel. A second AMD runner agreed with the first, except for "match 2000 paths" (-7.7% there). Gateway rows are CPU time per record. `hw-http-gateway` is not included.

**Slower**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| types: Px from and to f64 | 3.59 to 6.37 | +77.3% | 2.56 to 4.85 | +89.9% |
| proto: decode book snapshot, 40 levels | 81.92 to 118.14 | +44.2% | 55.10 to 68.22 | +23.8% |
| fast: decode presence map | 2.48 to 3.10 | +24.7% | 1.76 to 1.94 | +10.0% |
| proto: decode book delta | 25.96 to 28.49 | +9.8% | 20.08 to 21.54 | +7.2% |
| proto: decode subscribe | 24.91 to 26.55 | +6.6% | 19.31 to 19.93 | +3.2% |

**Faster**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| ring: seqlock write 128 B | 8.38 to 2.48 | -70.4% | 6.72 to 2.07 | -69.2% |
| ring: broadcast between two threads | 122.09 to 38.43 | -68.5% | 166.51 to 52.57 | -68.4% |
| ring: broadcast publish + read | 68.52 to 23.05 | -66.4% | 40.36 to 14.58 | -63.9% |
| lvc: apply book delta | 606.07 to 280.37 | -53.7% | 237.00 to 183.21 | -22.7% |
| lvc: read book | 178.60 to 120.01 | -32.8% | 127.49 to 74.12 | -41.9% |
| lvc: apply kv | 146.96 to 83.06 | -43.5% | 66.97 to 54.24 | -19.0% |
| ring: seqlock read 128 B | 4.26 to 2.48 | -41.8% | 2.58 to 2.06 | -19.9% |
| lvc: apply trade | 135.26 to 72.51 | -46.4% | 57.52 to 50.52 | -12.2% |
| gateway: kv conflated, 4 sessions | 155.85 to 104.63 | -32.9% | 106.35 to 83.49 | -21.5% |
| gateway: kv, 4 sessions | 306.83 to 236.09 | -23.1% | 168.47 to 129.24 | -23.3% |
| gateway: trade, 4 sessions | 250.78 to 196.91 | -21.5% | 137.46 to 105.26 | -23.4% |
| fast: decode message, 10 entries | 7527.57 to 6014.07 | -20.1% | 5970.45 to 4595.74 | -23.0% |
| gateway: book, 4 sessions | 320.98 to 263.68 | -17.9% | 180.21 to 137.97 | -23.4% |
| ring: broadcast publish | 10.73 to 9.71 | -9.5% | 10.54 to 7.97 | -24.4% |
| lvc: read record | 61.04 to 52.69 | -13.7% | 40.11 to 34.32 | -14.4% |

**About the same, within noise, or different on the two machines**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| lvc: match 2000 paths | 7603.61 to 8227.98 | +8.2% | 3364.05 to 3359.98 | -0.1% |
| ring: shm between two threads | 53.69 to 53.14 | -1.0% | 44.90 to 48.78 | +8.6% |
| ring: shm push + pop | 68.30 to 69.25 | +1.4% | 36.82 to 36.82 | +0.0% |
| types: build a kv slot | 4.35 to 4.35 | +0.0% | 2.83 to 2.84 | +0.1% |
| types: read a kv slot | 4.65 to 4.65 | +0.1% | 2.58 to 2.58 | -0.0% |
| lvc: resolve a path | 44.33 to 45.08 | +1.7% | 39.27 to 39.57 | +0.8% |
| proto: encode kv batch | 21.99 to 21.99 | +0.0% | 9.28 to 9.28 | +0.0% |
| proto: decode kv batch | 26.42 to 26.16 | -1.0% | 19.07 to 18.97 | -0.5% |
| proto: encode book delta | 28.78 to 28.48 | -1.1% | 13.38 to 13.13 | -1.9% |
| proto: encode book snapshot, 40 levels | 215.40 to 216.94 | +0.7% | 77.82 to 79.62 | +2.3% |
| proto: encode trade | 18.91 to 18.91 | +0.0% | 8.51 to 8.51 | +0.0% |
| fast: decode u64 | 5.70 to 5.80 | +1.8% | 4.16 to 3.21 | -22.7% |
| fast: decode i64 | 2.64 to 2.79 | +5.7% | 2.77 to 1.94 | -30.2% |

On Apple Silicon, updating the last-value store is 40 to 70% slower than in 0.1.0 (for example 82 to 126 ns for a key-value update), because of the data race fix in #7. On x86-64 it is faster.

### Known problems

Not fixed in this release:

- **FAST gap recovery can report success after losing data.** `RecoveryStateMachine` drops packets once its buffer is full and still goes `Online` after the snapshot.
- **A damaged `lvc.snap` still replaces the registry.** `load_snapshot` returns an error, but by then the registry has been taken from `registry.snap`.
- **`hw-http-gateway` is open by default.** It listens on all interfaces without a token and allows any web origin, so a web page someone opens could read and contribute values. Set `--api-token`, or bind it to a local address.
- **`hw-adapter-contrib` can lose a request body** that arrives in a second packet.
- `hw-core` saves no snapshot when a signal stops it, so values since the last timed snapshot are lost.
- Starting snapshots are skipped without a notice while a client has 1 MB queued.
- `Unsubscribe` is ignored, and `throttle_ms` applies to the whole session.
- A signal that interrupts the gateway's poll ends the gateway.
- `hw-http-gateway` keeps reporting `connected: true` if `hw-core` goes silent without closing the connection. Its explorer page sends no token, so it shows nothing when one is set.
- `ShmSpscConsumer::create` resets a ring file that adapters may still have open, which can crash them. Nothing enforces one producer and one consumer per ring.
- `hw-fast`: integers over 64 bits lose their high bits, `get_scaled_px` is wrong for scales above 10^12, `<increment>` is ignored on signed fields, unicode strings are decoded like ASCII, and hand-built templates have no nesting limit.

### Pull requests

- #2 Lint limits that can only go down
- #3, #4, #5, #6, #7 `hw-ring`: unsafe code reviewed, tested with Miri and loom, data race removed
- #8 `hw-types`, #9 `hw-proto`, #10 `hw-lvc`, #11 `hw-fast`, #12 `hw-gateway`, #15 `hw-http-gateway`: brought to the coding standard, with tests for malformed input
- #13 Login required before data
- #14 Limit on output queued for a client

The items under "New" were committed directly.

## 0.1.0

First public release.
