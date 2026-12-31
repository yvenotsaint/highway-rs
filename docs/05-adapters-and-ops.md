# Chapter 5: Writing Custom Adapters & Production Ops

## Writing an Isolated Adapter

See `bins/hw-adapter-sim/src/main.rs` for a complete zero-`tokio` reference implementation (`market.rs` next to it only makes up the prices):

1. Declare an `[[adapters]]` ring entry in `hw-core`'s TOML config (pick any custom `source_id` in `100..=65535`).
2. Attach with `ShmSpscProducer::open(&shm_path)`, which refuses a ring that another program writes to, and call `register_adapter(now_ns())`.
3. Emit `BusSlot::path_reg(...)` for each instrument using an adapter-local ID (`hw-core` remaps it to a canonical global `InstrumentId` in O(1)). IDs start at 1 and must be below 16,777,216. If a path is refused, `hw-core` logs a warning and ignores the records with that ID.
4. Push `BusSlot::kv_update`, `BusSlot::book_delta`, or `BusSlot::trade` records and call `prod.heartbeat(now_ns())` at least once per second. Set `LAST_IN_TXN` on the last book record of every update.
5. If `push` returns `false`, the ring is full and the record was not taken. Keep it and send it again, or the hub's book stays wrong. `has_room()` tells it before.
6. After each heartbeat, check `prod.ring_replaced()`. It returns `true` once `hw-core` has restarted, because every start makes a new ring file. Then open the path again, call `register_adapter`, register every instrument again and send all current values and complete books. Until you do, `hw-core` does not receive your records. (Unix only: on other systems it always returns `false`.)

## Using `hw-fast` for FIX/FAST 1.1 Feeds

`hw-fast` provides a pure-Rust, zero-`tokio` FAST 1.1 XML template loader (`parse_templates_xml`), stop-bit/PMAP/decimal decoder (`FastDecoder`), A/B UDP feed arbitrator + gap recovery state machine (`FeedArbitrator`, `RecoveryStateMachine`), and `mio` multicast receiver (`MulticastReceiver`), including optional 4-byte UDP preamble decoding (`decode_moex_preamble`).

`FeedArbitrator` reports a gap at once, so a packet that then comes on the slower line is a duplicate. `FeedSequencer` first holds the packets after the hole for a short time (`gap_wait_ns`) and returns all packets in order. It also notices when the sender starts its numbers again.

Some senders leave out the template id when it is the same as in the datagram before. Decode the datagrams of each channel in order and pass `last_template()` of one to `reset_with_template()` for the next.

## MOEX FAST Feeds (`hw-adapter-moex-fast`)

`hw-adapter-moex-fast` reads the UDP multicast of the Moscow Exchange. One process serves one market: `--market asts-fond` (equities and bonds), `asts-curr` (currency) or `spectra-forts` (derivatives).

**It has never run on a live feed.** All tests use packets that the tests encode themselves, by the templates of MOEX and its user guides. Compare its books with another source before you rely on them.

What you need is a market data connection to the exchange, a ring in `hw-core` and the templates. MOEX owns the templates, so they are not in this repository:

```bash
scripts/get-moex-fast-templates.sh /etc/highway/moex-fast
cargo run --release -p hw-core -- --config deploy/highway.moex-fast.toml
cargo run --release -p hw-adapter-moex-fast -- --market asts-fond --config deploy/moex-fast-asts-fond.toml
```

`deploy/moex-fast-asts-fond.toml`, `moex-fast-asts-curr.toml` and `moex-fast-spectra-forts.toml` are examples with the groups that MOEX publishes. Compare them with the current files of MOEX, and set `iface` to the address of the interface that receives each line. The adapter joins a group from any source. It cannot make source-specific joins, so these have to be set up in the network.

- **Published:** instruments as `MOEX.<BOARD>.<SYMBOL>` (`MOEX.TQBR.SBER`, `MOEX.RFUD.SIH7`), their definitions and trading status, books, and each trade by itself. ASTS books are added up from the order log (`OLR`), SPECTRA books come from `FO-BOOK-N`. Statistics and index values come from `MSR` (ASTS), `FO-TRADES` and `INDEX` (SPECTRA). The indices of the equities market have the path of their board, those of SPECTRA are `MOEX.IDX.<SYMBOL>`. The fixings of the currency market are not published.
- **Lines A and B:** two feeds whose names differ only in `_A` and `_B` are one channel (or set `channel`). The other line has 5 ms to deliver a missing packet.
- **Recovery:** with `snapshot_of = "<book channel>"` on the snapshot lines, books are published only once they are correct. After a late start or a loss the adapter joins the snapshot channel, and leaves it when all books are correct. `RESYNC_BEGIN` and `RESYNC_END` tell clients about it. Without snapshot lines, a book lacks everything from before the start.
- **Silence:** if a channel sends nothing for `silence_timeout_sec` (75 by default), not even a heartbeat, all instruments are `STALE` until it sends again. The log names the channel. The same holds from the start until every channel has sent something, which can take 30 seconds on a quiet SPECTRA channel. Lower the value only if you know how often your channels send heartbeats. A configured channel that never sends keeps everything `STALE`.
- **Receive buffer.** The adapter uses the default size of the system (`net.core.rmem_default`, often 212 KB). At the highest rate of a SPECTRA book channel, 20,480 kbit/s, that is less than 0.1 s. Raise it, for example to 16 MB, so that a short pause of the process loses nothing. `cargo test --release -p hw-adapter-moex-fast load -- --ignored --nocapture --test-threads 1` measures how fast the adapter is on your computer, with made-up packets.
- **`replay = true`** is for feeds that send the same messages in a loop: the definitions, and the images of the statistics (`MSS`, and the snapshots of `FO-TRADES` and `INDEX`). A lost status message is then repaired by the next round of definitions, and a lost or missed statistic by the next image. An image never replaces a newer value, and the trades in it are not published. Older configs work without these feeds. Then the statistics of a late start are missing until they change.
- **Connection of the exchange (ASTS):** when MOEX says that its feed has lost the trading system, everything is `STALE` until it says otherwise or data arrives again. After a start, the adapter takes this state from the snapshots, so it needs the snapshot lines to notice a connection that was lost before. When the trading system has started again, books and statistics are cleared and loaded anew.
- **Fractional lots (ASTS):** if an instrument is traded in parts of a lot, `LOTDIVIDER` says in how many, and sizes and `VOLTODAY` have `QTY_DECIMALS` decimal places.
- **New trading session:** the statistics of the last session, such as `OPEN`, `HIGH`, `LOW` and on SPECTRA also `SETTLEPRICE` and `OPENPOSITION`, become 0.
- **SPECTRA trades:** negotiated trades and bookings such as the exercise of options are left out. Trades carry the time at which they were made.
- **`book_depth`:** for the ASTS order log the `book_depth` of `hw-core`, for `FO-BOOK-20` 20.

Known limits:

- An instrument is published once its definition with a price precision has arrived. If a later definition has another precision, `DECIMALS` changes, and the book and all prices are sent again with it. These are several records, so for a moment some values still have the old precision. Records of books and trades say which precision they have.
- Whether MOEX sends trades again after a restart of its trading system is not documented. If it does, they are published twice.
- The seller's margin is not published. `HIGHLIMIT` and `LOWLIMIT` of options are the special ones of the additional weekend session while MOEX sends them.
- During a recovery `hw-core` shows the last published book.
- ASTS recovery assumes that the images of the books come one after the other and that none is left out of a cycle. This was not checked on real packets.
- MOEX sends no snapshot for an empty ASTS book, and nothing shows that the last packets of a snapshot cycle are lost. So the adapter takes a book for empty only after two whole cycles without it. Until then the book is not published, and `RESYNC_END` waits for it. If the snapshot of one book is lost on both lines in both cycles, the book is still wrongly empty.
- The full order log of SPECTRA (`ORDERS-LOG`) is not supported.
- The 5 ms and the number of changes kept during a recovery are estimates, there was no load test, and how long a full recovery takes is not known.

## Running the MOEX ASTS Bridge Adapters

> **Not run against MOEX.** Both programs were only tested with a stand-in for the exchange's library. Try them with a test login of the exchange first.

`hw-adapter-moex-asts` publishes instruments, statistics, trading status and order books as `MOEX.<BOARD>.<CODE>`, and the `STATUS` of each board as `MOEX.BOARDS.<BOARD>`. With `trades = true` it also sends every trade, with `indexes = true` the indices as `MOEX.IDX.<CODE>`. `hw-adapter-moex-asts-priv` publishes cash and positions as `PRIV.<OWNER>.<ACCOUNT>.CASH_<CURRENCY>_<SETTLE>` and `PRIV.<OWNER>.<ACCOUNT>.POS_<CODE>_<SETTLE>`, amounts that are due as `DUE_T<N>_<CURRENCY>` and limits as `LIMIT_<CURRENCY>`. Neither can send orders.

1. Get the client library (`libmtesrl.so`) and a login from the exchange. The library is not part of this repository. It is loaded when the program starts, so you can build without it.
2. Copy `deploy/hw-adapter-moex-asts.example.toml` or `deploy/hw-adapter-moex-asts-priv.example.toml` and fill in your values. The second one also needs an accounts file, see below. The password comes from an environment variable or a file. A new login must first get a new password, see "Changing the password of a MOEX login" below.
3. Declare an `[[adapters]]` ring for each program in the configuration of `hw-core`, and start the program with `--config`, `--shm-path` and the same `--source-id`.
4. Do not run `hw-adapter-moex-asts` and `hw-adapter-moex-fast` with `--market asts-fond` or `asts-curr` into the same `hw-core`. Both publish the same boards under the same paths and would overwrite each other.

What to know when you run them:

- **One session per login.** A second program with the same login can end the session of the first. Give each program a login of its own.
- **Lost connection.** All instruments become stale. The program connects again after 1 s, then 2 s, up to 60 s, and loads everything again.
- **Refused login, or a missing table or column.** The program does not try again, because repeated wrong logins can lock the account. It stays up, logs the reason and waits for you to restart it.
- **Unreadable value.** Only that instrument becomes stale and keeps its last good book. The program loads the table again at once, then after `reload_min_ms` (a minute), and doubles the wait up to an hour. The exchange sends some tables only once per session, `POSITIONS` and `ALL_TRADES` among them. For those the program logs in again, which makes everything stale for a moment.
- **Trades.** The trades of the day from before the start are left out. After a lost connection the missed ones follow. If `hw-core` stops reading, up to 10,000 trades per instrument wait.
- **Holdings with the same path.** Several rows can lead to one path, for example the same account and code with two dates. Then the path is stale and the log says so. This also holds for a table without key fields if one load has several such rows. Either name more columns in `settle = { columns = [...] }`, or add the rows up with `sum = true`.
- **Accounts.** One login can see many clients. The file named by `accounts` (`deploy/hw-adapter-moex-asts-priv.accounts.example.toml`) says which owner and account each account of the exchange belongs to. It must match exactly, also in signs and in upper and lower case. With any mistake in the file the adapter does not start, and a change needs a restart. `scope = "limits"` publishes the money of a firm and no positions. **Give the clients roles in `hw-core` with `mode = "enforced"`** (see `docs/04-protocol-and-rbac.md`): the file only decides the paths, not who may read them.
- **An account that is not in the file is not published.** The log says so once for each, with the last two characters only. `log_full_codes = true` shows the whole account.
- **Amounts that are due** (`kind = "due"`) have a tag for the day in their path and the date in `DUE_DATE` as `YYYYMMDD`: `DUE_T0_RUB`, `DUE_T1_RUB` and so on, with the type at the end if the table has one. `T0` is the trading day that the exchange names (`trade_date`), also if nothing is due on it. `T1` is the next day that has an amount, not always tomorrow. **Go by the date, not by the tag**: when the day changes all amounts move up, and for a moment two tags can show the same date. An amount of a day before the trading day is not published, and the log says so. Do not put a date into `settle`: every new date uses up a path of `hw-core` for good.
- **If the trading date is missing or unreadable**, all amounts that are due are stale until it comes.
- **Limits** (`kind = "limit"`) have their value in `LIMIT_VALUE`. With `set`, `STATUS` is 1 if the limit is set and 0 if not, and then `LIMIT_VALUE` is 0 and means nothing. How much of a limit is used is not published.
- **Decimal places** are in `AMT_DECIMALS` for money and in `QTY_DECIMALS` for positions: 2 and 0, or what `decimals` says for the table. An amount with more places makes the holding stale, it is not rounded.
- **Names of the exchange.** Clients can ask for the exact code of a security or currency, see "Names of the exchange" in [chapter 4](04-protocol-and-rbac.md). `unit` says what the quantities of a table count, such as `"lot"`; without it the unit is empty. If different codes lead to the same path, it has no names.
- **Key fields.** After the login the log names the columns that tell the rows of each table apart, or says that there are none. If a table has none and `sum = true` adds up several of its rows, a change does not say which row it is. The holding is then stale until the table is loaded again, which the program does by itself.
- **Positions with decimals of the type `ftFloat`** stay stale. The places of this type are those of the security (`DECIMALS` of `SECURITIES`). The interface does not say that this also holds for a balance, and money has no security at all. The adapter does not guess.
- **Status columns.** `STATUS`, `TRADINGSTATUS` and `TRADINGSESSION` are the ASCII code of the exchange's letter, for example 84 for `T`.
- **Deleted holdings.** Cash or a position that the exchange no longer lists becomes 0 and carries the `DELETED` flag. This also holds if it was closed while the adapter was down, see "Holdings After a Restart".

`--replay <file>` publishes rows from a JSONL file instead of connecting, for tests:

```json
{"table":"SECURITIES","rows":[{"SECBOARD":"EXMP","SECCODE":"DEMO","DECIMALS":2,"LAST":"10.50"}]}
```

`hw-mtesrl` is the safe Rust wrapper around the library, if you want to read other tables.

### Holdings After a Restart

An adapter for account data knows only what the exchange lists now. So `hw-core` takes care of what an earlier run of the adapter has left:

- **When the adapter starts again, all its old holdings become stale**, even if it was away for less than 3 seconds.
- **After a full load, what the load did not mention becomes 0 and carries the `DELETED` flag.** Clients that connect later get the flag too. A new value for the holding ends it.

A holding stays stale, with its old size, if nobody can know that it is gone:

- The load had a row that could not be read, an open position in a contract without a code, or several rows for one position.
- It is the money of a derivatives account (`hw-adapter-moex-plaza2-priv`). No row does not mean no money.
- The load mentions nothing at all of the owner (`<ENTITY>`).
- Another ring has the same `source_id`. **Give every adapter for account data a `source_id` of its own.**
- The adapter is `hw-adapter-hyperliquid-priv`, which has `--known-file` for this.

**Before you take a table or an account out of the config or the accounts file of an adapter, or use another login**, think of the holdings that it no longer lists. For the same owner they become 0, although they may still exist.

### The State of an Account

Every adapter for account data publishes one record for each account, and one for itself:

| Path | Fields |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.ACCOUNT` | `STATUS`, `COUNT`, `LOADED_AT`, `UPDATE_NO` |
| `PRIV.OPS.SOURCE_<SOURCE_ID>.FEED` | `STATUS`, `COUNT`, `LOADED_AT` |

- **`STATUS` of an account** is 1 while everything is loaded, 2 if it is complete, and 3 if something of it is missing or not up to date. The log says what. With the adapters for OKX, Bybit, Bitget and Deribit, 3 also means that a part of the account, such as its funding wallet, has not been heard of for too long, even if nothing was in it: a deposit or a first position would not be seen. A part that does not load for that long no longer keeps the account at 1. When the connection is lost, the record is `STALE` like all others.
- **`hw-adapter-moex-asts-priv` often cannot say which account is incomplete.** After a row that belongs to no holding, and while the trading date is missing, all accounts of the adapter have `STATUS` 3.
- **`COUNT` of an account** is the number of holdings that are neither `STALE` nor `DELETED`. Those with an amount of 0 count too. **If a client sees fewer, `hw-core` has refused some**, for example because it has no room for more instruments.
- **`LOADED_AT`** is when the adapter last finished loading everything, in nanoseconds since 1970. Changes since then do not move it.
- **`UPDATE_NO`** tells whether all holdings are from one moment, see "All holdings of an account from one moment" in [chapter 4](04-protocol-and-rbac.md).
- **`FEED` is for operators.** `COUNT` is the number of codes that the exchange has sent since the start and that the accounts file lacks. Set an alert on more than 0. The codes themselves are only in the log. `STATUS` is 3 if any account has 3. Give only operators the right to read `PRIV.OPS.*`.
- **No client can have the owner `OPS`.** The adapters do not start with it.
- An account has its record from its first holding on. Clients that read `PRIV.*` see these paths too, and each takes one instrument of `max_instruments`.

### Several Adapters for Account Data

One `hw-core` can take the account data of many logins, for example of three ASTS logins, two Plaza2 logins and four Hyperliquid accounts. Start one program for each login, or for each address of Hyperliquid. If one stops, only its own accounts become stale.

| Each program needs its own | ASTS | Plaza2 | Hyperliquid |
|---|---|---|---|
| Ring | `--shm-path` | `ring` in its config | `--shm-path` |
| Source id | `--source-id` | `source_id` in its config | `--source-id` |
| Login | `[session]` in its config | a client file for each login in `environment`, and an `app_name` | `--address` |
| Accounts | file named by `accounts` | file named by `accounts` | `--entity` and `--account` |
| Other file | | | `--known-file` |

```toml
# In the config of hw-core: one entry for each program.
[[adapters]]
name = "asts-priv-1"
source_id = 101
shm_path = "/dev/shm/hw-in-asts-priv-1.ring"
capacity = 4096

[[adapters]]
name = "asts-priv-2"
source_id = 102
shm_path = "/dev/shm/hw-in-asts-priv-2.ring"
capacity = 4096
```

- **The adapters for the accounts of OKX, Bybit, Bitget, Deribit and Binance are different**: one program takes any number of accounts, each as a `[[login]]` with a ring and a source id of its own. If one login is refused, the others go on. If the program stops, all of them become stale.
- **Give each pair of `owner` and `account` to one adapter only**, also if one login has the money of a client and another one the securities. Otherwise both write the same `ACCOUNT` record, and it can say that the account is complete when it is not. Use two names, such as `MXS_1` and `MXS_2`. Nothing checks this.
- **If two logins see the same account of the exchange**, put it into the accounts file of one of them.
- **A ring takes one program.** A second one ends with an error that names the process of the first. This does not work on Windows, and not with adapters or programs of version 0.7.0 and older.
- **A source id that several adapters have** makes the data of all of them stale when one stops. `hw-core` warns about it when it starts.
- `hw-core` reads its list of adapters only when it starts, so a new entry needs a restart. You can declare more rings than you use: one without a program does no harm.

### Borrowed Money

`CASH_DEBT` on a `CASH_*` path is everything that the account owes in that currency, with interest. It is never negative, and has the decimal places of the other amounts. Only `hw-adapter-okx-priv`, `hw-adapter-bybit-priv`, `hw-adapter-bitget-priv` and `hw-adapter-binance-priv` send it. Bitget tells it without interest, see its section.

**Do not subtract `CASH_DEBT` from `CASH_CURRENT`.** Many exchanges count borrowed money in the balance, but not every debt: one that comes from losses or fees was never added to it. `CASH_EQUITY` is what belongs to the client, where the exchange sends it.

### Changing the password of a MOEX login

The exchange gives a new login a first password that must be changed before the login is used. The adapters cannot do that. Change it once by hand, as follows, and do not start an adapter before.

**ASTS Bridge.** `hw-moex-asts-password`, which is built together with `hw-adapter-moex-asts`, changes it. **It has not changed a real password yet.** It was tested with the stand-in library, and with the real library and bridge program of the exchange only up to the login. Try it with a test login first.

1. Stop every program that uses the login.
2. Put the new password, and nothing else, into a file that only you can read. It may have at most 8 characters, although the interface has room for more: a login does not take a longer one. Blanks are not allowed. The exchange may ask for a mix of small and capital letters, digits and signs.
3. Run the program with the config of one of the adapters, which has the login and the current password:

   ```bash
   hw-moex-asts-password --config asts.toml --new-password-file new-password.txt
   ```

4. Store the new password where the adapters read it (`password_env` or `password_file`), and start them.

The program sends the change once and then logs in with the new password to prove it. It repeats nothing, because repeated wrong logins can lock the account. **Read the message before you run it again:**

| Exit code | Meaning |
|---|---|
| 0 | Changed, and a login with the new password works |
| 1, 2 | Not changed. The old password still counts |
| 3 | Changed, but the login with the new password failed, or the exchange gave no clear answer. The message says what to do. Do not run it again |

If you stop the program while it waits for the exchange, treat that like code 3: the change may have arrived.

It keeps the library's log off, because that would hold both passwords. If you connect through a bridge program of the exchange, that has its own log. Check that it does not record them.

**Plaza2.** The router of the exchange logs in, not the adapter, so the password is in the settings of the router. The first password must be changed **within 7 days**, or it becomes invalid. With it the router logs in, but no stream opens, and the adapter logs `it does not open` for each of them.

1. Run the program `change_password` that comes with the CGate library, with the address of your router:

   ```bash
   change_password --host 127.0.0.1 --port 4001
   ```

   It asks for the current password and the new one. The new one needs at least 8 characters of at least three of the four kinds (small letters, capitals, digits, signs), no character repeated three or more times, and must not have been used before. The program ends with exit code 0 if the change has worked. It needs the router's connection to the exchange: without one it only says `Certificate check failed` or that it cannot connect, and has changed nothing.
2. Get it right the first time. The exchange limits how often you may try.
3. The router keeps the old password. Put the new one into its settings (`router.ini`, `PASSWORD` in the section `[AS:NS]`) and restart it. All programs behind this router lose their connection meanwhile. If the router then has a wrong password, the adapter logs that the router is not logged in.

## MOEX Derivatives over Plaza2 (CGate)

**These two programs have not been run against MOEX, not even against a test stand.** All tests use a small stand-in library with the same C interface (`crates/hw-cgate/tests/fake`; building it needs a C compiler named `cc`). Check every published value against another source before you rely on it.

| Program | Publishes | Example config |
|---|---|---|
| `hw-adapter-moex-plaza2` | `MOEX.RFUD.<CODE>` (futures) and `MOEX.ROPT.<CODE>` (options): contract data, session state, statistics, aggregated books, and if configured trades, volatility and `MOEX.INDEX.<NAME>` | `deploy/moex-plaza2.example.toml` |
| `hw-adapter-moex-plaza2-priv` | `PRIV.<OWNER>.<ACCOUNT>.CASH_<CCY>` and `PRIV.<OWNER>.<ACCOUNT>.POS_<CODE>`: money, positions, and if configured variation margin | `deploy/moex-plaza2-priv.example.toml` and `deploy/moex-plaza2-priv.accounts.example.toml` |

Neither can send orders. `hw-cgate` declares no function that sends a message.

**What you need from the exchange.** The CGate library, its router program and the scheme files. They are not in this repository, and the exchange's licence applies to them. See "Terms of the Exchanges" below. The library is loaded from the path in the config, so everything builds without it. If the library needs a key, set the environment variable `HW_CGATE_KEY`; do not write it into the config. A new login must first get a new password, see "Changing the password of a MOEX login" above.

**Setting up.**

1. Add an `[[adapters]]` entry with the same ring path and `source_id` to the config of `hw-core`, one for each program.
2. Set `max_books` of `hw-core` to at least the number of futures and options. After a restart of the adapter every one of them gets a book record.
3. Give each program its own `app_name`. A login may allow only one session, so do not try these programs with a login that a running program uses.
4. Do not run `hw-adapter-moex-plaza2` and `hw-adapter-moex-fast --market spectra-forts` into the same `hw-core`. Both publish futures and options under the same paths and would overwrite each other.
5. Start with `--config <file>`. `--replay <file>` plays a file of JSON lines instead of connecting; `bins/hw-adapter-moex-plaza2/tests/example.jsonl` is an example.

**Accounts.** One login can see many clients. The file named by `accounts` says which owner and account each client code belongs to.

- **A code that is not in the file is not published.** The log says so once for each code, with the last two characters only. `log_full_codes = true` shows the whole code.
- Codes count exactly as the exchange sends them, so `ab001` and `AB001` can belong to two clients.
- `scope = "limits"` is for the row of the firm itself: its money is published, its positions are not.
- With any mistake in the file the adapter does not start. A change needs a restart of the adapter.
- **Give the clients roles in `hw-core` with `mode = "enforced"`** (see `docs/04-protocol-and-rbac.md`). The file only decides the paths, not who may read them.
- If several rows of the exchange claim to be the same holding, it is marked `STALE`, because nobody can know which one is right. The log names the path.

**What to expect.**

- Nothing is published until all streams of the config are online. Then everything is sent once, and after that only what changes, and only when the exchange has committed the transaction.
- If the connection or one stream is lost, all instruments are marked `STALE` until everything is online again. The waits between tries grow from `retry_min_ms` to `retry_max_ms`.
- After a lost connection a stream goes on from where it was, if that is safe. After a new life number, a wrong order of messages or a restart of the adapter it is loaded again.
- Tables are read by the names in the scheme that the library reports, so moved and added fields do no harm. If a needed field is missing or has another type, that stream stops with an error in the log. The others go on, but all instruments stay marked `STALE`. The field names are those of the schemes 9.6, 9.9 and 9.12. The exchange may already use a newer one. Without `settlement_price_open`, which 9.12 no longer has, `PREVSETTLEPRICE` is the settlement price of the last clearing.
- `SETTLEPRICE_CLR` is the price that the next clearing uses once the exchange has fixed it. Before that it is the price of the last clearing.
- The price step, step price and lot of an option are those of its series.
- Trades start with the program. Those made while the connection is lost are missing. Negotiated and technical trades are left out.
- Clients can ask for the exact code and the name of a contract, see "Names of the exchange" in [chapter 4](04-protocol-and-rbac.md).
- `LIMIT_<CURRENCY>` has the trading limit in `LIMIT_VALUE`, with the pledges. `STATUS` is 1 if the exchange checks it. If it is 0 there is no limit, and `LIMIT_VALUE` is 0 and means nothing. How much is used is not published, because the exchange has no such field; `CASH_AVAIL` is what is left.
- `CASH_CURRENT` is without pledges, which are in `CASH_COLLATERAL`. `CASH_OPEN` still has them, because the exchange does not say how much of it was pledged.
- In the code of a contract every special character becomes `_` in the path, and other letters than A to Z become `U` and their number. If two contracts of a session still have the same path, one is published and the log says so.
- A value that the exchange no longer sends becomes 0, because `hw-core` cannot forget a value. A closed position is 0. Money whose row is gone is marked `STALE`.
- If the exchange clears the table of positions, it can send them again later without saying when it is done. `hw-adapter-moex-plaza2-priv` then marks everything `STALE`, keeps the old values and loads the stream of positions again.

**Units.** Prices have as many places as `DECIMALS` says. `STEPPRICE`, `INITIALMARGIN`, `VALTODAY` and all `CASH_*` values have 2, `LIMIT_VALUE` and `POS_VM` too; for private data `AMT_DECIMALS` says so. `SWAPRATE` and `VOLAT` have 4, `POS_AVG_PRICE` has 5. What the exchange sends with more places is rounded, also `POS_VM`. Private money and limits are not: they become stale. `HIGHLIMIT` and `LOWLIMIT` are prices. The unit of `VOLAT` is not documented; it is passed on as it is. A lot that is not a whole number is not published.

## Crypto Exchange Adapters

`hw-adapter-binance`, `-bybit`, `-okx`, `-bitget`, `-deribit` and `-hyperliquid` read public data without a login. Besides prices, books and trades they publish the following. All six can also select instruments by pattern and follow new listings, see below.

**`LASTTRADEDATE`** is the day on which a dated future or an option expires, as `YYYYMMDD` in UTC. Perpetuals and spot do not have it. Hyperliquid has no dated contracts.

**`TRADINGSTATUS`** has the same meaning on all six exchanges. The numbers are those of the FIX field 326, which `hw-adapter-moex-fast` uses too. (`hw-adapter-moex-asts` and `hw-adapter-moex-plaza2` publish the codes of their own interfaces.)

| Value | Meaning | Binance | Bybit | OKX | Bitget | Deribit |
|---|---|---|---|---|---|---|
| 17 | Every kind of order is accepted | `TRADING` | `Trading`, `PreLaunch` in continuous trading | `live` | `online` | `open` |
| 2 | Halted or restricted for a time | `HALT`, `BREAK`, `END_OF_DAY`, `CANCEL_ONLY`, `TRADING_HALT`, `TRADING_CANCEL_ONLY`, `CLOSED_MARKET` | none | `suspend`, `rebase`, `post_only` | `limit_open`, `limit_close`, `restrictedAPI`, `offline` | `settlement`, `locked`, `halted` |
| 21 | Listed, trading has not begun | `PENDING_TRADING` | `PreLaunch` before or in its opening auction, `PendingOpen` | `preopen` | `listed` | none |
| 18 | Over for good, or no longer listed | `PRE_DELIVERING`, `DELIVERING`, `DELIVERED`, `PRE_SETTLE`, `SETTLING`, `CLOSE` | `Delivering`, `Closed` | `expired`, `settling` | in or before delivery | `delivered`, `inactive`, `archivized` |
| 20 | A state that the adapter does not know | any other | any other | any other | any other | any other |

Hyperliquid only says whether a perpetual is delisted (18). Everything else that it lists is 17.

- **How fast a change arrives.** OKX, Bitget, Deribit and the futures of Binance send changes over the websocket. All adapters also ask for the list of instruments every 60 seconds. For Bybit, Hyperliquid, Binance spot and the options of Binance that is the only source, so they ask every 10 seconds, and a halt is known after about 11 seconds at most. Hyperliquid has a list for its own perpetuals, one for spot and one for each builder, and with more than two of them the adapter asks less often, up to every 60 seconds.
- **What the lists cost.** In a minute, Binance spot counts 120 of the 6000 points of an address, or 240 if one of the names is unknown, and its options 6 of 400. Hyperliquid counts 120 to 240 of 1200. Bybit takes 600 requests in five seconds, and the adapter sends at most a few. Each adapter behind the address adds as much.
- **After a lost connection** the next list decides, so a change that the websocket missed is not lost.
- **An instrument that leaves the list** is 18 after it was missing for a minute.
- **`SRC_STATUS` is something else.** It says whether the adapter receives data. A halted instrument can be `ONLINE`, and one that is `STALE` keeps its last `TRADINGSTATUS`.
- **Deribit** can lock a whole currency. That is not evaluated.

**Options of Binance** (`hw-adapter-binance --product option`) are published as `BINANCE.OPT.<symbol>`, for example `BINANCE.OPT.BTC-270326-50000-C`, with `STRIKE`, `OPTIONTYPE`, order book, trades, mark and index price, greeks and volatilities:

- The order book has at most 20 levels. Binance sends a book only when it changes. One that does not change after the start is loaded over REST, at most 160 in a minute, because Binance allows few requests for options. Until then the option is `STALE`, with the best prices that come every second with the mark price.
- `BID_IV` and `ASK_IV` are 0 without a bid or an offer.
- Trades, book sizes and `VOL24H` are in contracts. One contract of XRP is 100 coins and one of DOGE 1000.
- Up to 100 options of a coin share a connection, and the mark prices of each coin come over one more. If that one is lost, only the options of that coin become `STALE`. The mark prices of all options are about 500 KB per second.
- Options on gold and silver have trading hours, and outside of them the status 2.

**Selecting by pattern** (all six adapters):

```bash
hw-adapter-deribit --network mainnet --select 'BTC-*' --instruments ETH-PERPETUAL --max-instruments 1500
hw-adapter-okx --network mainnet --inst-type OPTION --select 'BTC-USD-*' --max-instruments 1500
hw-adapter-binance --network mainnet --product usdm --select '*USDT' --max-instruments 300
hw-adapter-binance --network mainnet --product option --select 'BTC-*' --max-instruments 1000
hw-adapter-hyperliquid --network mainnet --select '*,xyz:*' --max-instruments 250
```

- `--select` takes comma-separated patterns on the names of the exchange. A `*` stands for any characters. Put them in quotes, or the shell may replace them.
- `--max-instruments` is required. The fixed names of `--instruments`, `--symbols` or `--coins` come first, then the others in the order of their names. What finds no room is left out, and the log says how many. It moves up when others are delisted.
- **A new listing** is found with the next list, up to about a minute later (10 seconds on Bybit and Binance spot). It is found sooner if the exchange announces it over the websocket. It is `STALE` until its order book is there.
- **New strikes and new expiries of options** are new listings like any other. The exchanges add strikes at any hour of the day when the price moves, also to expiries that have been listed for weeks. Set `--max-instruments` well above the number of today: without room, a new strike is left out until another option expires.
- **A delisted instrument** gets the status 18, is marked `STALE`, and its subscriptions end once the list says that it is over, or it was missing from the list for a minute.
- Choose `instrument_capacity` and `max_books` of `hw-core` with room to spare. `hw-core` never gives the number of an instrument to another one, so every new listing takes one for good, also over restarts, as long as `registry.snap` is kept. Bitcoin options alone are several hundred instruments, with new ones every day.
- Clients get a new instrument by themselves if a pattern they subscribed to covers it.

| Exchange | What is special |
|---|---|
| Binance | The order books of futures need no loading with `--book-depth` up to 20, which is the default: Binance sends the best levels again after every change, and all books are there within about 20 seconds. With more levels, and on spot, they load at about 90 a minute. Spot keeps thousands of old pairs on its list as halted, so a pattern chooses a pair only while it is traded. |
| Bybit | Options must start with the coin, such as `BTC-*`. Every 100 symbols have a connection of their own, because Bybit takes topics of at most 21,000 characters on each. Patterns for linear and inverse contracts also choose those in the state `PreLaunch`, which are traded before their coin exists. |
| OKX | Options must start with their family, such as `BTC-USD-*`. Every 100 instruments have a connection of their own. OKX takes three new connections in a second from an address, so an adapter opens one every 0.4 seconds, and 1500 options need about 6 seconds. Several adapters behind one address do not wait for each other; if OKX refuses a connection, the adapter tries again. |
| Bitget | Every 16 symbols have a connection of their own, because Bitget advises fewer than 50 channels on each. It allows 100 connections from one address, so all adapters behind it can have 1600 symbols together. Tokenized shares on the spot market are left out, because the websocket does not have them. |
| Deribit | A pattern with a `*` before the first `-` asks for the list of all currencies, which takes about 10 seconds. At most 8 connections, of at least 160 instruments each, because Deribit counts the requests of all connections of an address together. With all 4750 instruments that is about 600 on each. Deribit also takes only 32 connections from an address, with other programs and REST requests. |
| Hyperliquid | At most 250 coins for all adapters behind one address. Every 50 coins have a connection of their own, and Hyperliquid allows 10 connections from an address. `*` means the perpetuals of the exchange itself, `xyz:*` those of the builder `xyz`, and `@*` and `*/USDC` the spot pairs. Upper and lower case matter. |

**24-hour statistics** are `OPEN24H`, `HIGH24H`, `LOW24H`, `VOL24H` and `VAL24H`. They cover the last 24 hours at every moment. `OPEN`, `HIGH`, `LOW`, `VOLTODAY` and `VALTODAY` belong to a trading day and start over with it, so they are not used here.

- `OPEN24H`, `HIGH24H` and `LOW24H` are prices with `DECIMALS` places. 0 means that there was no trade.
- `VOL24H` has the unit of the trades and book sizes, with `QTY_DECIMALS` places. For contracts that are counted in pieces it is a number of contracts.
- `VAL24H` is the turnover in the currency of the price, with 2 places.

| Exchange | Not published, because the exchange does not send it in this form |
|---|---|
| Binance | `VAL24H` of COIN-M (sent in the coin) |
| Bybit | `OPEN24H` and `VAL24H` of options |
| OKX | `VAL24H` of everything but spot |
| Bitget | nothing |
| Deribit | `OPEN24H`; `VAL24H` of options and of some spot pairs |
| Hyperliquid | `HIGH24H` and `LOW24H` |

`OPENPOSITION` has the unit of the trades and book sizes, except on the coin futures of Bitget: there it is an amount of the coin, because Bitget sends it so, while the others are in US dollars.

A Binance contract without trades can lack all five until the exchange sends its first statistics. For options it sends them only after a trade, so most have none for a while after a start.

`hw-core`, `hw-tap` and the clients must know the five keys by name. Upgrade them together with the adapters.

## Account Data of Hyperliquid

`hw-adapter-hyperliquid-priv` publishes the balances and positions of one account. Hyperliquid shows every account to everyone, so it needs only the address. It has no key and cannot send orders. Orders and fills are not published.

```toml
# In the config of hw-core
[[adapters]]
name = "hyperliquid-priv"
source_id = 101
shm_path = "/dev/shm/hw-in-hyperliquid-priv.ring"
capacity = 4096
```

```bash
hw-adapter-hyperliquid-priv --network mainnet --source-id 101 \
  --shm-path /dev/shm/hw-in-hyperliquid-priv.ring \
  --address 0x0000000000000000000000000000000000000001 \
  --entity DESK1 --account HL_1 --known-file /var/lib/highway/hl_1.known
```

| Path | Values |
|---|---|
| `PRIV.<ENTITY>.<ACCOUNT>.POS_<COIN>`, such as `POS_BTC` or `POS_XYZ_TSLA` | `POS_CURRENT` (negative if short), `POS_AVG_PRICE`, `POS_VM` (unrealised profit), `POS_LIQ_PRICE` (0 if there is none), `POS_LEVERAGE`, `POS_IM` (margin used) |
| `PRIV.<ENTITY>.<ACCOUNT>.CASH_PERP`, and `CASH_PERP_<BUILDER>` for each market of a builder that is used | `CASH_EQUITY`, `CASH_AVAIL` (can be withdrawn), `CASH_BLOCKED` (margin used) |
| `PRIV.<ENTITY>.<ACCOUNT>.CASH_SPOT_<TOKEN>` | `CASH_CURRENT`, `CASH_BLOCKED` (on hold), `CASH_AVAIL` (the difference) |

All of them have 8 decimal places.

- **Use `mode = "enforced"` under `[rbac]`** in the config of `hw-core`. With `open` every client can read `PRIV.*`.
- **One program for each account**, with a `source_id` and a ring of its own. Hyperliquid allows 10 accounts for all programs behind one address. For a sub-account or a vault give its own address. An API wallet (agent) has an address too, but no balances.
- **Unified accounts and portfolio margin.** There the spot balances are all the money, and the margin accounts only show parts of it. So `CASH_PERP` is not published, or is 0 if it was published before. The program asks for the mode of the account every minute. Until it knows the mode, `CASH_PERP` is not published or `STALE`. For up to a minute after a change of the mode the values can still be those of the old one.
- **The unit of `CASH_PERP_<BUILDER>`** is the collateral token of that market, which is not always USDC. The program does not tell which one it is.
- **How fresh the values are.** Hyperliquid sends the whole account about every 5 seconds, not after every trade. Do not use them for the risk check of an order.
- **A closed position is 0**, and so is a balance that is gone. The exchange leaves both out, so the program compares the values of the positions with their total first. If that does not fit, what is missing becomes `STALE` and keeps its size.
- **`--known-file`** remembers what was published. `hw-core` restores old values from its snapshot, and without the file a position that was closed while the program was down would stay there with its old size, marked `STALE`. The file has names, but no sizes and no address. Give each account its own.
- **`STALE`** is everything while the connection is lost, one half (positions and margin, or spot) if Hyperliquid has sent nothing new for it for 30 seconds, and a value that is not understood or does not fit into 64 bits. The log says why.

## Account Data of OKX

`hw-adapter-okx-priv` publishes the balances and positions of any number of OKX accounts. Every account needs an API key of its own that **can only read**. The program refuses every other key, and it can send nothing but six requests that read, and on its stream a login and a subscription to balances and positions. Orders and fills are not published.

> **It has never run with a real key.** Its tests use an invented exchange on the same computer. Try it with a demo account first, and compare what it shows with the page of OKX.

```toml
# In the config of hw-core, once for each account
[[adapters]]
name = "okx-priv-a1"
source_id = 201
shm_path = "/dev/shm/hw-in-okx-priv-a1.ring"
capacity = 4096
```

```bash
hw-adapter-okx-priv --config /etc/highway/hw-adapter-okx-priv.toml
```

Examples of all three files are in `deploy/`: `hw-adapter-okx-priv.example.toml` for the settings, `hw-adapter-okx-priv.accounts.example.toml` for the owners of the accounts, and `hw-adapter-okx-priv.key.example.toml` for a key.

**The key**

- Give it the permission **Read** and no other. With `trade` or `withdraw` the login does not start.
- **Bind it to the address of the server.** Without that the login does not start either, unless `allow_unbound_key = true` is set. Keys for the demo do not need it.
- The key file must belong to the user that runs the program, with the mode `0600`. Keys are never given on the command line.
- `region` is the site where the account is registered: `global` (www.okx.com), `eea` (my.okx.com) or `us` (app.okx.com). A key works only there. Turkey is not supported.
- A sub-account needs a key of its own. The key of the main account does not show it.
- The program asks every minute what the key can do. If it got more rights, or OKX does not accept it or its signature, all holdings of the account become `STALE`, the other accounts go on, and it checks again after 10 minutes.
- **A right that is missing for one call** holds only that part, for example the positions: it is `STALE`, the account is not complete, and it is asked again after 10 minutes. The rest goes on. If OKX refuses the question about the key itself, the whole account stops.
- **A refused address.** If something before OKX answers with status 403, all logins send no request for a minute, or longer if the answer says so.

**The connections.** Each login keeps one connection to the stream, on port 443: `ws.okx.com`, `wseea.okx.com` or `wsus.okx.com`, for the demo `wspap.okx.com`, `wseeapap.okx.com` or `wsuspap.okx.com`. OKX allows 30 for each account, with those of other programs, and three new ones in a second from one address. The program starts at most two in a second, so 100 logins need about 50 seconds after a start. The loads do not wait for that.

**The accounts file** says whose account each one is, by the `uid` that OKX itself reports for the key. So a key in the wrong place never shows a client the data of another. An account that is not in the file is not published. All account names begin with `OK_`.

| Path | Values |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.POS_<INSTRUMENT>`, such as `POS_BTC-USDT-SWAP` | `POS_CURRENT` in contracts (negative if short), `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` (unrealised profit), `POS_LIQ_PRICE`, `POS_LEVERAGE` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_UTA_<COIN>`, the trading account | `CASH_CURRENT` (the balance as OKX shows it), `CASH_AVAIL`, `CASH_BLOCKED`, `CASH_EQUITY`, `CASH_DEBT` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_FUND_<COIN>`, the funding account | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_UTA_USD`, the whole trading account in dollars | `CASH_EQUITY`, `CASH_COLLATERAL`, `CASH_AVAIL`, `POS_IM`, `POS_MM`, `POS_VM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_UTACCY_<COIN>`, only in the Futures mode, where each coin has a margin of its own | `CASH_EQUITY`, `CASH_AVAIL`, `POS_IM`, `POS_MM`, `POS_VM` |

- **The ending of a position.** `_L` and `_S` are the long and the short side in the long/short mode, and `_I` is isolated margin. Spot with margin has the currency of the margin too: `POS_BTC-USDT_USDT`.
- **Names that do not fit** into 32 characters end with a hash. The exact name is in `NameInfo`.
- **Totals and coins are two views of the same money.** Never add them up.
- **Decimal places** are in `DECIMALS` for prices, `QTY_DECIMALS` for sizes and `AMT_DECIMALS` for amounts. Usually they are 8. With 8 places an amount ends at 92 billion. For coins of which an account has more, set `places = { PEPE = 2 }`. Otherwise that balance is `STALE`.
- **`POS_VM` is in the currency of the margin**, such as USDT or BTC, and not always in dollars. `NameInfo` has it.
- **A value of 0 can mean "not given".** OKX leaves out some values, depending on the mode of the account. The field is then missing, or 0 if it had a value before. **`POS_LIQ_PRICE` 0 or missing does not mean that a position cannot be liquidated.**
- **How fresh the values are.** A stream brings every change of a position or of the trading account at once, and prices, profits and margins about every 5 seconds. Everything is also loaded every 60 seconds, as a check. Do not use the values for the risk check of an order.
- **Without the stream nothing becomes stale at once.** Positions and the trading account are then loaded every 10 seconds until it is back. If the loads fail as well, they become `STALE` after 30 seconds. The program gives the stream up and starts a new one if its regular messages stay away for more than 20 seconds, or if two loads in a row show another size for a change that the stream had told already, or if the stream still shows a holding that the loads have closed. A newer change in a load alone is no reason, because its message may still come. OKX repeats only what there is: without a position or a coin, silence is normal, and the loads come every 10 seconds instead.
- **The funding account has no stream.** It is loaded every 30 seconds, and is `STALE` after 120 seconds without a good answer. When more than 70 percent of the request limit is used, all loads become slower, and these times longer.
- **A closed holding becomes 0** as soon as the stream says so. OKX says nothing when an option or a future expires. Then two loads in a row must lack it, which takes up to about 20 seconds. A message of the stream that only repeats the old state does not keep it open. If the loads fail meanwhile, it becomes `STALE` after 90 seconds. In the funding account one load is enough. An error never closes anything. A spot margin position of size 0 is closed, unless margin is left in it.
- **If loads and stream disagree for good.** A load with an older time than a message is not used at first. If three loads in a row that were asked after the message still say otherwise, they count, and the log says so. A later load that shows the holding after all counts too, and so does a newer message.
- **Totals.** A message of the stream that lacks a field of the total leaves its value as it was; only a load takes it away.

**Not shown**

- **Spot margin shorts**: they are `STALE` without a size, because OKX contradicts itself about their unit. **In the Futures mode the debt of a spot margin position is nowhere.**
- The margin of a single position, for the same reason. The totals have it.
- Money in trading bots, copy trading and earn products, and positions of bots and of copied traders. The log says so if OKX reports any. Bot money is part of `CASH_EQUITY`.
- Event contracts.

## Account Data of Bybit

`hw-adapter-bybit-priv` publishes the balances and positions of any number of Bybit accounts. It works like the program for OKX: every account needs a key of its own that **can only read**, and the program can send nothing but seven requests that read, and on the stream a login, two subscriptions and pings. Orders and fills are not published.

> **It has never run with a real key.** Its tests use an invented exchange on the same computer. Try it with a demo account first, and compare what it shows with the page of Bybit.

```bash
hw-adapter-bybit-priv --config /etc/highway/hw-adapter-bybit-priv.toml
```

`hw-core` needs an entry in `[[adapters]]` for each account, as for OKX. Examples of the three files are in `deploy/`: `hw-adapter-bybit-priv.example.toml`, `hw-adapter-bybit-priv.accounts.example.toml` and `hw-adapter-bybit-priv.key.example.toml`.

**The account** must be a unified account of version 2.0. Older ones are refused.

**The key**

- Make a **read-only** key of the type "system-generated", for positions, options, spot and the wallet. The program refuses every key that can write.
- It also refuses a read-only key with rights that it does not need: withdrawals, Bybit Pay, P2P, cards, affiliates, block trades, posts, FIX, and every right that it does not know.
- **Bind it to the address of the server.** Without that the login does not start, unless `allow_unbound_key = true` is set. Such a key ends after 90 days, and the log warns 14 days before. Keys for the demo and the testnet do not need an address.
- `region` is the site where the account is registered: `global` (bybit.com), `tr`, `kz`, `ge`, `ae`, `eu`, `id`, `jp` or `hk`. A key works only there. Ask Bybit first whether `eu` gives keys for a program of your own. The demo is only at `global`.
- A sub-account needs a key of its own.
- The program asks every 30 seconds what the key can do and which margin mode the account has. If the key got more rights, or Bybit refuses it, all holdings of the account become `STALE`, and it checks again after 10 minutes. They also become `STALE` if the key could not be checked for 15 minutes.

**The accounts file** says whose account each `uid` is, as for OKX. All account names begin with `BY_`.

| Path | Values |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.POS_<SYMBOL>`, such as `POS_BTCUSDT` | `POS_CURRENT` (negative if short), `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` (unrealised profit), `POS_LIQ_PRICE`, `POS_LEVERAGE`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_UTA_<COIN>`, the unified account | `CASH_CURRENT`, `CASH_BLOCKED` (only spot orders), `CASH_EQUITY`, `CASH_DEBT`, `POS_IM`, `POS_MM`, and with isolated margin `CASH_AVAIL` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_FUND_<COIN>`, the funding wallet | `CASH_CURRENT`, `CASH_AVAIL` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_UTA_USD`, the whole unified account in dollars | `CASH_CURRENT`, `CASH_EQUITY`, `CASH_COLLATERAL`, `CASH_AVAIL`, `POS_IM`, `POS_MM`, `POS_VM` (without options) |

- **The unit of a size depends on the contract.** Linear contracts and options count in the coin, inverse contracts such as `BTCUSD` in dollars. Profit and margins are in the currency of the settlement: USDT, USDC, or the coin for inverse contracts. `NameInfo` has both.
- **In hedge mode** a position ends with `_L` or `_S`, for the long and the short side.
- **With isolated margin there is no total.** If there was one before, it stays `STALE`. `CASH_UTA_USDT` is then always there, also with 0.
- **With portfolio margin** Bybit gives no margin, leverage or liquidation price for a single position, and no margin for a single coin. These fields are then missing, or 0 if they had a value before. **`POS_LIQ_PRICE` 0 or missing does not mean that a position cannot be liquidated.**
- **`CASH_CURRENT` contains coins that were borrowed for spot margin.** `CASH_EQUITY` is what belongs to the client.
- **Totals and coins are two views of the same money.** Never add them up.
- **How fresh the values are.** A stream brings a change of a position or of the balance of a coin at once. Bybit sends nothing when only prices move, so profits, margins, equity and totals come with the loads: positions and the unified account every 10 seconds, the funding wallet every 60 seconds. They become `STALE` after 30 and 180 seconds without a good answer, even if the stream goes on. Do not use them for the risk check of an order.
- **Without the stream only the speed is lost.** The loads go on as before. The program gives the stream up and starts a new one if a load shows a new size of a position and the stream has not told it within 10 seconds. A quiet stream alone is normal. For the sites `ae` and `eu`, and for the testnet of `jp` and `hk`, Bybit documents no private stream, so the program uses none there.
- **If the stream and the loads disagree**, the newer one counts. If three loads in a row contradict a message, the loads win, also if the message comes again and again.
- **A closed holding becomes 0** as soon as the stream says so, or when two loads in a row lack it, at least 5 seconds apart. That takes up to about 20 seconds, in the funding wallet about 70. After each of these loads the program also asks for that symbol or coin alone, and closes nothing that Bybit still shows there. It asks for at most 20 in one load, and for at most 5 seconds. The others are `STALE` until it is their turn. An error never closes anything.
- **A key without the right for a part** makes that part `STALE`. The rest goes on. The program sends a refused request again only after 10 minutes.
- **An error for one settlement currency**, such as USDC, does not stop the other linear contracts. From the second failed load on, the positions in that currency are `STALE`. So are, until the error is over, positions that the loads no longer show, because nothing is closed while an answer is missing.
- **The request limit.** Bybit counts all requests from one address: 600 in 5 seconds. The program uses at most 300, for all accounts together. One account needs about 35 to 60 in a minute, because each list with positions takes one request more, and a few more while its balances change. With more than about 40 to 70 accounts the loads become slower, and the times above longer. If Bybit blocks the address, the program asks nothing for 10 minutes, and everything becomes `STALE`.

**Not shown:** money in earn products, trading bots, copy trading and loans, the greeks of options, and the funding wallet of the demo. Bybit does not say whether its balances contain stocks.

## Account Data of Bitget

`hw-adapter-bitget-priv` publishes the balances and positions of any number of Bitget accounts. It works like the program for OKX: every account needs a key of its own that **can only read**, and the program can send nothing but requests that read. Orders and fills are not published.

> **It has never run with a real key.** Its tests use an invented exchange on the same computer. Try it with a demo account first, and compare what it shows with the page of Bitget.

```bash
hw-adapter-bitget-priv --config /etc/highway/hw-adapter-bitget-priv.toml
```

`hw-core` needs an entry in `[[adapters]]` for each account, as for OKX. Examples of the three files are in `deploy/`: `hw-adapter-bitget-priv.example.toml`, `hw-adapter-bitget-priv.accounts.example.toml` and `hw-adapter-bitget-priv.key.example.toml`.

**The account** must be a unified account, with the level basic, advanced or isolated. Classic and hybrid accounts and other levels are refused. While Bitget moves an account, its holdings are `STALE`.

**The key**

- Make a **read-only** key with a passphrase, of the HMAC kind. The program refuses every key that can write.
- Give it exactly the areas "Unified account management" and "Unified account trade". "Copy trading positions" may be there too. Any other area is refused, and so is a missing one of the first two.
- **Bind it to the address of the server.** Without that the login does not start, unless `allow_unbound_key = true` is set. Demo keys do not need an address.
- `region` is `global`, the only one.
- A sub-account needs a key of its own.
- The program asks every 30 seconds what the key can do and which kind of account it has. If the key got more rights, or Bitget refuses it, all holdings of the account become `STALE`, and it checks again after 10 minutes. If it cannot check for 10 minutes, they become `STALE` too.
- **For the demo**, make the key in the demo trading of Bitget and set `network = "demo"`. There is no testnet.

**The accounts file** says whose account each user id is, as for OKX. All account names begin with `BG_`.

| Path | Values |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.POS_<SYMBOL>`, such as `POS_BTCUSDT` | `POS_CURRENT` (negative if short), `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` (unrealised profit), `POS_LIQ_PRICE`, `POS_LEVERAGE`, `POS_IM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_UTA_<COIN>`, the unified account | `CASH_CURRENT`, `CASH_EQUITY`, `CASH_AVAIL`, `CASH_BLOCKED` (only spot orders), `CASH_DEBT` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_FUND_<COIN>`, the funding account | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_UTA_USD`, the whole unified account in dollars | `CASH_EQUITY`, `CASH_COLLATERAL`, `POS_VM`, `POS_IM`, `POS_MM` |

- **Sizes of USDT and USDC futures count in the coin.** Their profit and margin are in USDT or USDC.
- **Coin-margined futures are shown without values, as `STALE`.** Bitget does not say in which unit their sizes count. The path tells that there is a position, and it becomes 0 when it is closed.
- **In hedge mode** a position ends with `_L` or `_S`, for the long and the short side. **With isolated margin** it also ends with `_I`, such as `POS_BTCUSDT_L_I`.
- **With the account level isolated**, the total has only `CASH_EQUITY`.
- A position has no `POS_MM`: Bitget gives a rate and no amount. `POS_LIQ_PRICE` 0 or missing does not mean that a position cannot be liquidated.
- **`CASH_CURRENT` contains coins that were borrowed.** `CASH_EQUITY` has the loans taken off.
- **`CASH_DEBT` is the borrowed amount without interest.** It is left out when more may be owed than that: when the balance is negative, when the equity is more negative than the loan, or when Bitget gives no equity or loan. A client may then see 0 where a number was before. **So 0 or missing does not prove that nothing is owed.** Look at `CASH_EQUITY`.
- **Totals and coins are two views of the same money.** Never add them up.
- **How fresh the values are.** Positions and the unified account are loaded every 10 seconds, the funding account every 60 seconds. A stream brings changes of positions, coins and totals sooner; `CASH_DEBT` and `POS_IM` of a position come only with the loads. Positions and the unified account become `STALE` after 30 seconds without a good load, the funding account after 180 seconds. A quiet stream makes nothing `STALE`. Do not use these values for the risk check of an order.
- **The loads decide.** If three loads in a row show an older state than a message of the stream, the third one is taken.
- **A closed holding becomes 0** at once when the stream says that a position has ended. Otherwise a position needs about 10 seconds, a coin of the unified account about 20, and in the funding account about 60. A coin with a loan stays until Bitget's list of loans lacks it too. An error never closes anything.
- **A part that Bitget refuses for the key**, or does not offer in the demo, becomes `STALE` and is asked again after 10 minutes. The rest goes on.
- **The request limit.** The program uses at most 5,600 requests in a minute from one address, for all accounts together. One account needs about 30, more when its stream is busy. With more than about 100 accounts the loads can become slower, and the times above longer. If Bitget says that there are too many requests, all accounts pause for 30 seconds to 5 minutes. Only the first 80 accounts of a program have a stream; the others have loads only.

**Not shown:** earn products and Cash+, trading bots, copy trading, loans outside the unified account, CFD, Stock+ and the OTC account. An account that leads copy trading may lack those positions, and the log says so.

## Account Data of Deribit

`hw-adapter-deribit-priv` publishes the balances and positions of any number of Deribit accounts. It works like the program for OKX: every account needs a key of its own that **can only read**, and the program can send nothing that changes an account. Orders and fills are not published.

> **It has never run with a real key.** Its tests use an invented exchange on the same computer. Try it with an account of the testnet first, and compare what it shows with the page of Deribit.

```bash
hw-adapter-deribit-priv --config /etc/highway/hw-adapter-deribit-priv.toml
```

`hw-core` needs an entry in `[[adapters]]` for each account, as for OKX. Examples of the three files are in `deploy/`: `hw-adapter-deribit-priv.example.toml`, `hw-adapter-deribit-priv.accounts.example.toml` and `hw-adapter-deribit-priv.key.example.toml`.

**The account** can be a main account or a subaccount. Each one needs a key of its own, and one `[[login]]`.

**The key**

- Give it `account:read` and `trade:read`. The program refuses every key that can write, and every right that it does not know. Read rights for the wallet, block trades, block RFQ and custody are accepted, but not needed.
- **Bind it to the address of the server.** Without that the login does not start, unless `allow_unbound_key = true` is set. Keys of the testnet (`network = "testnet"`) do not need an address. There is no demo network.
- The key file has the client id and either the client secret, or for an Ed25519 key the file with the private key. The secret is never sent to Deribit.
- The program checks the key at every login and then every minute. If the key got more rights, or Deribit refuses it, all holdings of the account become `STALE`, and the program tries again after 10 minutes. It warns 30 days before a key expires.
- **At most 31 accounts on one server address.** Deribit takes 32 connections from an address, and a renewal of a login needs one more for a moment. Other programs on the same address count too, such as the one for the public prices of Deribit, so the real number is lower then. Above 31 the program warns, but starts.

**The accounts file** says whose account each id is, as for OKX. The code is the id that Deribit shows for the account. All account names begin with `DB_`. With `scope = "limits"` only balances are published. An account that is not in the file is not published.

| Path | Values |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.POS_<INSTRUMENT>`, such as `POS_BTC-PERPETUAL` | `POS_CURRENT` (negative if short), `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` (profit), `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_MAIN_<COIN>`, one coin | `CASH_CURRENT` (balance), `CASH_EQUITY`, `CASH_AVAIL` (what can be withdrawn), `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_CROSS_USD`, the whole account with cross collateral | `CASH_EQUITY`, `CASH_COLLATERAL` (margin balance), `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_SEG_<COIN>`, the margin account of one coin | `CASH_EQUITY`, `CASH_COLLATERAL` (margin balance), `CASH_AVAIL` (available funds), `POS_IM`, `POS_MM` |

All of them also have `DECIMALS`, `QTY_DECIMALS` and `AMT_DECIMALS`. A value that Deribit does not give is missing, or 0 if it had one before. **There is no `CASH_DEBT`**, no leverage and no liquidation price.

- **The unit of a size depends on the contract.** Inverse futures and perpetuals, such as `BTC-PERPETUAL`, count in dollars. Linear futures and all options count in the coin. `NameInfo` has it.
- **Prices are as Deribit quotes them**, so an option that settles in its coin has its price in that coin. Profit and margins are in the currency of the settlement, which `NameInfo` has too.
- **`POS_VM` of a future** is the floating profit since the last settlement; older profit is already in the balance. **Of an option** it is the whole profit of the position.
- **Cross or segregated is a setting of the account.** With cross collateral there is one total in dollars, otherwise one total for each coin. Totals and coins are two views of the same money. Never add them up. If the setting changes, the totals of the old one stay `STALE` until the program starts again.
- **Which coins appear.** Coins with money, and coins that had some since the program started. An account with nothing at all shows `CASH_MAIN_USDC` with 0.
- **How fresh the values are.** A stream brings changes of balances at once, and positions after a trade. Positions are also loaded every 5 seconds and balances every 10 seconds. They become `STALE` after 20 and 35 seconds without a good load, also if the stream goes on, and later if the loads are slowed down by the request limit. A lost connection makes everything `STALE` at once. Do not use these values for the risk check of an order.
- **`CASH_BLOCKED` comes only with a load**, so it can be a few seconds older than the other values of the coin.
- **A total can be `STALE` for a short time** after a message that changes a coin but does not tell the total. The next load brings it back; if messages never stop, this takes up to about a minute.
- **A closed holding becomes 0** at once if a load shows it with size 0. If a message shows size 0, the size is 0 at once, and the next load closes the position. A position that is only missing needs two loads that lack it, a few seconds. A coin that is missing from a load is `STALE` and asked for by its name: it becomes 0 if balance and equity are 0, else its values are published again. `CASH_MAIN_USDC` is not closed this way. An error never closes anything.
- **The request limit** is counted by Deribit for each account, and one account needs only a small part of it. If Deribit still says that there are too many requests, that account is `STALE` and waits 5 to 60 seconds; the others go on.
- **Sizes must be exact to 8 places.** Deribit can send a size with a tiny error from adding binary numbers, such as `0.30000000000000004`; that is accepted. A larger difference makes the position `STALE`. A very large size that was added up in hundreds of steps can for this reason be `STALE`, or differ by one in the 8th place.
- **Other amounts have 8 places** and are rounded. For a coin of which an account can have more than 92 billion, set fewer in `places`.
- **A position is `STALE`** if the program cannot read it: a combination, an instrument that is not in the list of Deribit yet, or a linear future whose two sizes do not agree.

**Not shown:** orders and fills, greeks, spot trades as positions (they are balances), locks of a currency (only in the log), and isolated positions of subaccounts that the key of the main account cannot see (the log says that there are some).

## Account Data of Binance

`hw-adapter-binance-priv` publishes the balances and positions of any number of Binance accounts. Every account needs a key of its own that **can only read**, and the program can send nothing but requests that read. Orders and fills are not published.

> **It has never run with a real key.** An early version was tried on a demo account: spot, USD-M and COIN-M balances and positions were read and were right, options could be reached, and the streams of spot, USD-M, COIN-M and options connected. **Everything under `/sapi` (the key check, the kind of the account, margin, Earn, the funding and P2P wallets, the wallet overview), portfolio margin, and a change that arrives through a stream have only run against an invented exchange** on the same computer. Compare what it shows with the pages of Binance before you rely on it.

```toml
# In the config of hw-core, once for each account
[[adapters]]
name = "binance-priv-a1"
source_id = 221
shm_path = "/dev/shm/hw-in-binance-priv-a1.ring"
capacity = 4096
```

```bash
hw-adapter-binance-priv --config /etc/highway/hw-adapter-binance-priv.toml
```

Examples of all three files are in `deploy/`: `hw-adapter-binance-priv.example.toml` for the settings, `hw-adapter-binance-priv.accounts.example.toml` for the owners of the accounts, and `hw-adapter-binance-priv.key.example.toml` for a key.

**The account** is a classic account or a portfolio margin account of the kind `PM_2`. Portfolio Margin Pro and other kinds are refused. Only binance.com is supported, so `region` is `global`. The testnet is not supported; `network` is `mainnet` or `demo`.

**The key**

- Give it **Enable Reading** and no other right. The program refuses a key with any right to trade, borrow, transfer or withdraw, and with any right that it does not know. The right to read through FIX is accepted too.
- **Bind it to the address of the server.** Without that the login does not start, unless `allow_unbound_key = true` is set.
- An Ed25519 key, which Binance prefers, or a key with a secret. The key file must belong to the user that runs the program, with the mode `0600`. Keys are never given on the command line.
- A sub-account needs a key of its own.
- The program asks every 5 minutes what the key can do, and also when the spot stream ends. If the key got more rights, or Binance refuses it, all holdings of the account become `STALE`, the other accounts go on, and it checks again after 10 minutes. If the check itself cannot be made for 10 minutes, everything becomes `STALE` too.
- **A demo key cannot be checked**, because Binance has no such call for demo. The program says so in the log. Never put a real key into a demo setup.

**The calls that are not `GET`.** Binance wants `POST` for the funding wallet, although the call only reads. `POST` also creates, and `PUT` keeps alive, the "listen key" of a stream of USD-M, COIN-M, options, margin and portfolio margin. A listen key only opens the stream that tells about the account. None of these calls can trade or move money, they are made only after the key check has succeeded, and the program has no way to send `DELETE` or a body. The listen key is kept out of the log.

**The accounts file** says whose account each one is, by the `uid` that Binance itself reports for the key. So a key in the wrong place never shows a client the data of another. An account that is not in the file is not published. All account names begin with `BN_`. With `scope = "limits"` an account shows balances and limits, and no positions.

| Path | Values |
|---|---|
| `PRIV.<OWNER>.<ACCOUNT>.CASH_SPOT_<COIN>`, the spot wallet | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_USDM_<COIN>` and `CASH_COINM_<COIN>`, the futures wallets | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_EQUITY`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_USDM_USDT`, or `CASH_TOTAL_USDM_USD` in the multi-assets mode | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_EQUITY`, `POS_VM`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.POS_<SYMBOL>`, a USD-M position, such as `POS_BTCUSDT` | `POS_CURRENT` (negative if short), `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` (unrealised profit), `POS_LIQ_PRICE`, `POS_LEVERAGE`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.POS_<SYMBOL>`, a COIN-M position, such as `POS_BTCUSD_PERP` | the same, with `POS_CURRENT` in contracts |
| `PRIV.<OWNER>.<ACCOUNT>.LIMIT_POS_<SYMBOL>`, for each symbol with a USD-M position | `LIMIT_VALUE` (the largest value allowed), `LIMIT_USED` (not given while both sides are open) |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_CROSS_<COIN>`, cross margin | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED`, `CASH_DEBT`, `CASH_EQUITY` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_ISO_<PAIR>_<COIN>`, isolated margin, such as `CASH_ISO_BTCUSDT_BTC` | the same five |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_CROSS_BTC` | `CASH_EQUITY`, `CASH_DEBT` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_CROSS_USDT` | `CASH_COLLATERAL` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_OPT_<COIN>`, the options wallet | `CASH_CURRENT`, `CASH_AVAIL` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_OPT_USDT` | `CASH_EQUITY`, `POS_VM`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.POS_<SYMBOL>`, an option, such as `POS_BTC-270326-100000-C` | `POS_CURRENT` in contracts, `POS_AVG_PRICE`, `MARK_PRICE`, `POS_VM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_PM_<COIN>`, portfolio margin | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED`, `CASH_DEBT` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_PM_USD` | `CASH_EQUITY`, `CASH_COLLATERAL`, `CASH_AVAIL`, `POS_IM`, `POS_MM` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_EARNF_<COIN>`, Simple Earn flexible | `CASH_CURRENT` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_EARNL_<COIN>`, Simple Earn locked | `CASH_CURRENT`, `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_FUND_<COIN>`, the funding wallet | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED` |
| `PRIV.<OWNER>.<ACCOUNT>.CASH_P2P_<COIN>`, the P2P wallet | `CASH_CURRENT`, `CASH_AVAIL`, `CASH_BLOCKED` |

A portfolio margin account has its futures positions and limits at the same paths as a classic account.

- **The unit of a size** is the coin for USD-M, and contracts for COIN-M and options. `NameInfo` says `contract` for those, but not how much one contract stands for. Profit and margins of a COIN-M position are in its coin, such as BTC, and those of options in USDT. COIN-M has no total.
- **In hedge mode** a position ends with `_L` or `_S`, for the long and the short side.
- **An isolated futures position** has the same path as a cross one.
- **In the multi-assets mode** of USD-M, Binance does not say in what the margins of a single position are, so `POS_IM` and `POS_MM` of a position are missing. Without that mode the USD-M total counts USDT only, and the log says so if a position is settled in another coin.
- **`CASH_DEBT`** is what was borrowed plus the interest. `CASH_CURRENT` of a cross or isolated margin coin contains borrowed coins; `CASH_EQUITY` is the net amount.
- **US shares** are in the funding wallet as `CASH_FUND_EQ_<TICKER>`, such as `CASH_FUND_EQ_AAPL`. **Their unit is shares, not money.** This has not been seen with a real account.
- **bStocks** (tokenised shares) are ordinary coins here. Binance can apply a multiplier to the quantity that it displays, and **it is not verified whether the balances are before or after it.**
- **The same money can show in several places. Never add them up.** A flexible Earn position can also appear in the spot wallet, as a coin that begins with `LD`. Totals and coins of a margin wallet are two views of the same money.
- **Decimal places** are in `DECIMALS` for prices, `QTY_DECIMALS` for sizes and `AMT_DECIMALS` for amounts. Usually they are 8. With 8 places an amount ends at 92 billion. For coins of which an account has more, set `places = { PEPE = 2 }`.
- **A value can be missing.** Where Binance gives none, the field is missing. **A missing `POS_LIQ_PRICE`, or 0, does not mean that a position cannot be liquidated.**

**How fresh the values are**

| Wallet | Loaded every | `STALE` without a good answer after |
|---|---|---|
| Spot | 30 seconds, 60 while its stream runs | 90 seconds |
| USD-M, COIN-M, portfolio margin | 30 seconds | 90 seconds |
| Margin, options, funding | 60 seconds | 3 minutes |
| Earn, P2P | 5 minutes | 15 minutes |

- The spot stream brings changed balances at once. The other streams only say that something changed, and the program then loads: at once after a quiet time, and then at most every 5 seconds for futures, 10 for margin and portfolio margin, and 15 for options. These pauses double when more than half of a request limit is used. Funding, P2P and Earn have no stream.
- Without a stream, the loads go on as in the table. There is none for margin and portfolio margin on demo.
- With many accounts, or when much of a request limit is used, all of these times become longer.
- Do not use the values for the risk check of an order.

**A closed holding becomes 0** when Binance lists it with nothing in it, or, for positions, limits, Earn, funding and P2P, when two whole answers in a row lack it. The second one follows a few seconds after the first. An option also closes when its day of expiry (UTC) is over and two answers lack it. A coin or an isolated pair that is only missing from a list of spot, futures, margin, options or portfolio margin becomes `STALE`, not 0, and so do an option that has not expired and a COIN-M position of portfolio margin. `CASH_SPOT_USDT` is always there, also with 0. An error never closes anything.

**`STATUS` and completeness.** `PRIV.<OWNER>.<ACCOUNT>.ACCOUNT` is described under "The State of an Account". With Binance an account is often not complete, because a list cannot prove that nothing is missing: **an account with margin, options or portfolio margin never is.** So **a demo account never becomes complete**, since it always asks for options. Read the values anyway; they are marked `STALE` one by one.

**Money elsewhere.** Every 10 minutes the program asks which wallets of the account have money. If one has money that it does not read, such as copy trading or trading bots, or a wallet with a name that it does not know, the account is not complete, the log names the wallet, and an account that was loaded is loaded once more. It can be complete again after three such answers in a row show nothing unread, which takes about half an hour. The names of the wallets are assumed and have not been seen with a real account. If the question itself fails, the last answer stays for 30 minutes (longer where many logins make the program ask less often); after that the account is not complete until the question succeeds again. Before the first answer, the account is not complete.

**The request limit.** Binance counts requests by the address, together with all other programs there, and the program keeps to about half of each limit. As a rough figure, one address serves about 20 accounts with futures and options at the times above, and about 200 with loads up to ten times slower; busy accounts lower both numbers. Beyond that, values become `STALE`. If Binance says there were too many requests, the program waits, and nothing is closed.

**Demo** has spot, USD-M, COIN-M and options only. Margin, portfolio margin, Earn, funding, P2P and the wallet overview are not read. Demo options use the options testnet of Binance.

**Not shown**

- Orders and fills, and the greeks of options.
- Stock options, dual investment, on-chain yields, soft staking, Discount Buy, Portfolio Account investor, shares on loan, unsettled money, copy trading and trading bots.
- Loans and other debts, apart from `CASH_DEBT` of margin and portfolio margin.
- The options of a portfolio margin account.
- USD-M of an account in the credits trading mode (`BNFCR`).
- Accounts of Portfolio Margin Pro.

## Databento

`hw-adapter-databento` publishes any dataset of Databento, live or from files.

> **It has never run on a live feed.** Its tests use a made-up gateway on the same computer that speaks Databento's protocol, with invented data. Compare its first live data with another source before you rely on it.

```bash
export DATABENTO_API_KEY=...
hw-adapter-databento --shm-path /dev/shm/hw-in-databento.ring \
  --dataset GLBX.MDP3 --schemas mbo,trades,statistics,status --stype-in parent \
  --symbols ES.FUT,NQ.FUT --max-instruments 200
```

| Option | Meaning |
|---|---|
| `--dataset` | One dataset, such as `GLBX.MDP3`. Start one adapter with its own ring for each dataset |
| `--schemas` | What to publish, see below. Default `mbp-1,trades`. The definitions always come too |
| `--symbols` | Up to 5000 names, or `ALL_SYMBOLS` |
| `--stype-in` | How the names are written: `raw_symbol` (default), `parent`, `continuous` or `instrument_id` |
| `--select` | Patterns such as `ES*`. Of what the symbols bring, only these are published |
| `--max-instruments` | The most instruments to publish. Required for `ALL_SYMBOLS`, `parent` and `continuous`. The log says how many were left out |
| `--book-depth` | Levels on each side, 20 by default and at most 50 |
| `--gateway` | `HOST:PORT` instead of the gateway of the dataset |
| `--api-key-file` | File with the key. Without it, the key is in `DATABENTO_API_KEY`. The key is never an argument and never in the log |

### Schemas

| Schema | Published as |
|---|---|
| `mbo` | Full order book, and the trades if no other schema has them |
| `mbp-10`, `mbp-1` | Order book with 10 levels or 1, and the trades if neither `trades` nor `tbbo` is there |
| `cmbp-1` | Best prices of all venues together |
| `trades` | Trades with the side of the aggressor |
| `tbbo`, `tcbbo` | Trades, and the best prices at each of them if no better schema is there |
| `bbo-1s`, `bbo-1m`, `cbbo-1s`, `cbbo-1m` | Best prices. The last trade becomes `LAST`, `QTY` and `TIME`, but no trade |
| `statistics` | `OPEN`, `HIGH`, `LOW`, `CLOSEPRICE`, `SETTLEPRICE`, `WAPRICE`, `HIGHLIMIT`, `LOWLIMIT`, `OPENPOSITION` |
| `status` | `TRADINGSTATUS`, with the numbers of the crypto adapters |
| `ohlcv-1d` | `OPEN`, `HIGH`, `LOW`, `CLOSEPRICE`, `VOLTODAY` |

Only one schema can fill the books. Two of them, or `mbp-1` with `tbbo`, are refused at the start. Not every dataset has every schema.

Left out, because `hw-core` has no place for them:

- `ohlcv-1s`, `ohlcv-1m`, `ohlcv-1h`, `ohlcv-eod` and `imbalance` are refused.
- Statistics about auctions, volatility, delta, blocks, fixings and the cleared volume of the day before. Also settlement prices of CME from before the official one.
- Currency, underlying and other texts of the definitions: the bus has no texts.

### Instruments

The definitions give `DECIMALS`, `MINSTEP`, `LOTSIZE` (contract multiplier or round lot), `STEPPRICE`, `HIGHLIMIT`, `LOWLIMIT`, and for options `STRIKE` and `OPTIONTYPE`. The expiry is `LASTTRADEDATE` as `YYYYMMDD` in UTC, for bonds `MATDATE`. New instruments appear while the adapter runs. One that is deleted, or expired a day ago, gets `TRADINGSTATUS` 18 and becomes stale. The numbers that Databento gives the instruments change from session to session, which the adapter follows by name.

| Dataset | Path | `source_id` |
|---|---|---|
| `GLBX.MDP3` | `CME.FUT.X`, `CME.OPT.X`, `CME.SPREAD.X` | 6 |
| US stocks, all venues together (`EQUS.MINI`, `XNAS.BASIC`) | `US.EQ.X` | 7 |
| US stocks of one venue (`XNAS.ITCH`, and each venue in `EQUS.SIP`) | `US.EQ_XNAS.X`, `US.EQ_IEXG.X` | 7 |
| `OPRA.PILLAR` | `US.OPT.X` | 14 |
| Any other, such as `IFEU.IMPACT` | By its first part: `IFEU.FUT.X`, `IFEU.OPT.X` | 15 |

- Other boards are `BOND`, `FX`, `SPOT`, `IDX` and `OTHER`.
- **Venues never share a book.** If a dataset has several, each has its own path. Trades from outside the exchange have one too, such as `IFEU.FUT_XOFF.X`. Only schemas and datasets with the best prices of all venues put everything under one path.
- Names that a path cannot hold get `_` and eight characters of a hash at the end.
- Two adapters whose datasets share paths, such as two that publish `US.EQ.X`, would overwrite each other. Run only one of them.
- If two adapters have the same `source_id` and one stops, the instruments of both become stale, until the other one sends them again.

### Prices and books

- A price, size or time that Databento marks as missing is not published. A trade without a time has the time 0. A statistic that the exchange takes back becomes 0, because `hw-core` cannot forget a value.
- `DECIMALS` comes from the price step and the strike, and is at least 6 for stocks and 9 without a price step. It stays the same until the adapter restarts. A price that needs more decimals is left out, not rounded, with one warning for each instrument. If it belongs to a level of the book, the instrument is stale until all levels fit again.
- A book from `mbo` is stale until its snapshot is complete, and changes only at the end of an event. After lost records it stays stale until a new session has loaded it. The adapter starts one for this at most every 10 minutes.
- An instrument that is first listed while the adapter runs has no snapshot. Its `mbo` book starts empty. If not all definitions came at the start, the adapter cannot tell which ones are new, and their `mbo` books stay stale until the exchange clears them or a new session loads them.

### When the connection breaks

- Everything becomes stale. The next login comes after 1 second, then 2, 4 and so on up to 60. Silence for 15 seconds counts as a broken connection.
- The adapter asks for what came during the outage, if it was not longer than an hour. Trades that were already published are not sent again. `mbo` has no such replay. **If `mbo` is the only schema with trades, those of the outage are missing**, so ask for `trades` too.
- **A refused key or subscription is not tried again.** The adapter logs the reason and stays alive with everything stale, so that a supervisor does not restart it into the same refusal. Correct it and restart the adapter. Too many connections for the key is not such a refusal: that is tried again.
- SIGTERM and Ctrl+C close the connection and mark everything stale.

### Files

`--replay <file>` plays files instead, without a key: DBN files of Databento, also compressed with zstd. Repeat it for several files of one dataset, with the definitions first. Play one day at a time, because the numbers of the instruments change.

A file with one JSON object per line also works, as before, in a format of the adapter's own: `definition`, `mbp-1`, `trades` and `statistics` with prices as whole numbers of 10^-9. It knows CME (`CME.FUT`, `CME.OPT`, `CME.SPREAD`) and US stocks (always `US.EQ`).

## Who Sees What

`access.toml` holds users, groups and visibility rules. `hw-access-admin` changes it. You can also edit it by hand, but the program writes it anew, so your comments are lost then.

A rule names a whole path (`MOEX.TQBR.SBER`) or a parent topic ending in `*` (`MOEX.TQBR.*`). The user's own rules go first, then the rules of their groups; in each step the most specific topic wins, and on the same topic `hide` wins. If no rule fits, `default` holds. `PRIV.*` and `PRIVATE.*` are hidden unless a rule names them, and `show *` does not.

### Setting it up

```bash
alias access='hw-access-admin --file access.toml'
access init --default hide          # a new file, never over an old one
access group add equities
access set group:equities 'MOEX.*' show
access set group:equities 'MOEX.RFUD.*' hide
access user add alice
access member add equities alice
access set user:alice 'PRIV.C001.*' show
access user token alice --out alice.token
access check
```

### Everyday Commands

| Command | What it does |
|---|---|
| `show`, `show alice` | The whole file; the rules of one user in the order in which they are tried |
| `explain alice MOEX.TQBR.SBER` | Shown or hidden, and why |
| `set user:alice\|group:equities\|anonymous TOPIC show\|hide\|inherit` | Set or remove one rule |
| `group add\|remove NAME` | A group with members cannot be removed |
| `member add\|remove GROUP USER` | Who is in a group |
| `user add\|remove\|enable\|disable NAME` | A disabled user is refused but keeps the settings |
| `user contribute NAME on\|off` | May the user write contributed values |
| `admin add NAME --out FILE`, `admin remove NAME` | Who may administer; an admin token opens no data |
| `default show\|hide`, `anonymous on\|off` | What holds without a rule; whether unknown tokens get in |

### Tokens

`user token NAME --out FILE` makes a new token, writes it to a new file that only you can read (mode 0600) and puts only its hash in `access.toml`. The token is never printed. Hand the file over and delete it. The old tokens stop working, unless you add `--keep-old` while the user changes over; run the command again without it afterwards.

### Changes and the Audit Log

- A change is written to `access.toml.new` and renamed over the old file, so a reader never sees half a file. The owner, group and mode of the file are kept, and a symbolic link stays. Run the program as the user that owns the file, or as `root`. Programs that run as other users read the file through its group and mode `0640`.
- If the owner cannot be kept, or a group that may read the file, nothing is changed.
- `access.toml.new` is also the lock. If the program says that another one is writing and none is, delete that file.
- Each change adds one line to `access.toml.audit.log`: time (UTC), who (`cli:` and your user name) and what, for tokens only their number. A line with `failed:` means that the change before it was not made. `init` is not logged.

### The Page for Administrators

`hw-http-gateway --access-file access.toml --admin-bind 127.0.0.1:7493` also opens a page at `http://127.0.0.1:7493/`. It is off without `--admin-bind`. Make the first admin with `access admin add ops --out ops.token` and type that token into the page. The browser keeps it until the tab is closed or you log out.

The page shows who sees what, as a tree of topics, and changes users, groups, members, rules, the default and `[anonymous]`. It can make a new token for a user and shows it once. Admins and token hashes are changed with `hw-access-admin` only, so a stolen admin token cannot make itself permanent. It can still add users and tokens, so after a theft remove the admin, then check the users and the audit log.

In the tree, `3 of 5 seen` counts the instruments below a topic that the gateway has now and how many of them the chosen one sees. A parent topic is shown as a whole if both numbers are equal. The line below the counts tells what holds for the topic itself, which is what holds below it where no more specific rule does. A group is shown as a user who is in that group only. The gateway has no `PRIV.*` data, so private topics are listed only if a rule names them; type others into the field above the tree.

- Every request but the page needs `Authorization: Bearer <admin token>`. A token in the address is not read. Without it the answer is `401`. A user's token opens nothing here, and an admin token opens no data on the normal listener.
- It does not encrypt. To use it from another computer, use an SSH tunnel or a TLS proxy.
- A request from another web page is refused, also with `--allow-origin`. On a loopback address the `Host` header must name `localhost` or a loopback address, so a proxy on the same computer must send such a `Host`.
- Each change is checked against the file that the page last read. If the file has changed, or another program is writing it, the answer is `409` and nothing is changed. A change holds on the normal listener at once. The audit log names the admin as `admin:NAME`.

| Request | Answer |
|---|---|
| `GET /v1/access` | `{revision, default, anonymous, groups, users, admins}`, with the number of tokens of each user |
| `POST /v1/access` `{revision, edit}` | `{revision}`. `400` faulty edit, `403` `add_admin`, `remove_admin` and `set_tokens`, `409` changed meanwhile or busy, `500` cannot write |
| `POST /v1/access/token` `{revision, user, keep_old}` | `{revision, token}`, the only time the token is sent |
| `GET /v1/topics?who=user:alice&under=MOEX.` | The next level: `[{topic, name, instruments, shown, setting, reason}]`. `who` is `user:NAME`, `group:NAME` or `anonymous` |
| `GET /v1/explain?user=alice&path=MOEX.TQBR.SBER` | `{shown, reason}` |

An `edit` is, for example, `{"op":"set_topic","who":{"user":"alice"},"topic":"MOEX.*","visibility":"hide"}`. `op` is one of `add_group`, `remove_group`, `add_user`, `remove_user`, `set_member`, `set_topic`, `set_disabled`, `set_contribute`, `set_default` or `set_anonymous`.

## Terms of the Exchanges

You need your own agreements with an exchange, and its terms decide what you may do with its software and its data. For example, the Moscow Exchange treats automatic processing for algorithmic trading or risk management as non-display use, which needs an agreement of its own; see [its page on market data](https://www.moex.com/s3503) for the rules in force. See also `DISCLAIMER.md` in the repository.

## Production Operations

- **Stopping `hw-core`:** `SIGTERM` or Ctrl+C saves a snapshot and ends it. A second signal ends it at once. If it cannot open its port, or if the gateway fails later, it ends with an error. The check for the port comes first, so a second `hw-core` by mistake does not take the rings of the first.
- **HTTP gateway:** `hw-http-gateway` listens on `127.0.0.1:7490`. To reach it from other computers, set `--http-bind` and always a token: `--api-token-file <file>` reads it from a file, which only the user of the gateway should be able to read. `--api-token <token>` also works, but shows the token in the list of processes. An empty file and both options together are refused. Other web pages than its own are refused unless you name one with `--allow-origin`. It does not encrypt, so put a TLS proxy in front of it outside a private network. It never serves `PRIV.*`, because all its users share one login at `hw-core`.
  - **Users of their own:** `--access-file <file>` names a file with users, groups and what each of them sees. It cannot be given with `--api-token` or `--api-token-file`. Every request logs in with its own token, sent as before (the last word of `Authorization`, or `?token=`). Without a known token a request gets `401`, unless the file has `[anonymous]`. A disabled user always gets `401`.
  - **Page for administrators:** `--admin-bind <address>` changes the file from a browser. See "The Page for Administrators" above. An admin token gets `401` on the normal listener, also with `[anonymous]`.
  - The gateway does not start with a faulty file. It reads changes by itself, and they hold from the next request. While the file is faulty the last good rules stay. The log says once when that begins and once when it ends.
  - `/v1/catalog` and `/v1/lvc` answer for a hidden path as for one that does not exist, and `count` and `sources` cover only what the user sees. `/health` then leaves out the number of instruments. `MOEX.ROPD.*` follows the rules of `MOEX.ROPT.*`.
  - `POST /v1/contrib` needs `contribute = true` and a path that the user sees. Otherwise it answers `403`, whether the path exists or not. The body must be a JSON object with a `path`.
  - The gateway's own token (`--hw-token`) must see at `hw-core` everything that the gateway should serve, including any `PRIVATE.*` paths. `PRIV.*` is never served.
  - Gaps in `seq` still hint at hidden activity, but never show which path it is. See "What a client can still infer" in [chapter 4](04-protocol-and-rbac.md).
- **Client gateway (new, its protocol may still change):** `hw-client-gateway` is a TCP client of `hw-core`, keeps a copy of all public values and books, and serves them to many websocket clients, so that none of them can disturb the hub. With `--access-file` it shows each user only what the access file allows; on another computer it needs a copy of the file, written with a rename at the end. See "Websockets" in `docs/04-protocol-and-rbac.md`.
  - `--hub-token-file` names the file with its token, which must not allow private data; what it gets under `PRIV.` and `PRIVATE.` is dropped in any case. `--instrument-capacity` must be at least the `instrument_capacity` of `hw-core`, and `--book-depth` its `book_depth`.
  - Clients need a token that `hw-core` has in its list. With `mode = "open"` it has none, and then only `--allow-anonymous` lets clients in, all of them.
  - It listens on `127.0.0.1:7492` and does not encrypt. For other computers set `--bind` and put a TLS proxy in front. Behind a proxy all clients have one address, so set `--max-clients-per-address` (100 by default) to the number of all clients, and `--max-failed-logins` to 0, which turns that limit off: otherwise one client with wrong tokens locks out all others. Let the proxy limit connections and logins for each address instead. The gateway does not read `X-Forwarded-For`.
  - `--max-failed-logins` (20) is how many logins of one address can fail in a minute. After that its logins are refused for up to a minute, also good ones; clients that are logged in stay. Expired tokens count too, so raise it if many people share one address.
  - Without `--access-file` each client costs `hw-core` one short connection a minute, which checks its token again, and one line in its log. The gateway keeps the token in memory for that.
  - A token file should be readable only by its owner; the gateway warns at its start if it is not.
  - Each client needs an open file. Raise the limit of the system (`ulimit -n`) above `--max-clients` (2,500 by default).
  - **Private data:** off by default. With `--private-data` each client that asks for private paths gets its own connection to `hw-core`, with its own token, which the gateway keeps in memory while the client is connected and never logs. It cannot be used with `--allow-anonymous`.
    - `hw-core` allows 1,200 connections by default. `--max-private-clients` (1,000) limits those of this gateway, and `--max-private-clients-per-user` (20) those of one user, or of one token without `--access-file`. Set `max_sessions` in `[gateway]` above `--max-private-clients`, plus one for the gateway, plus short ones for logins without an access file, plus all other clients of the hub. If it is too low, clients are closed with 4013 and try again.
    - `hw-core` keeps the last 65,536 records for its connections by default. When hundreds of clients log in at once or their rights change, it can be busy for a tenth of a second or more, and with several 100,000 records a second that is too few: every client then gets a `Gap` and the present state again, and trades of that moment are lost. A client that needs all holdings of an account from one moment has to connect again then, see chapter 4. The log says `gateway broadcast overrun`. Raise `broadcast_capacity` under `[node]` then, a power of two. 524,288 takes about 90 MB more.
    - Such a client needs two open files at the gateway and one at `hw-core`. Raise `ulimit -n` for both.
    - Give `hw-core` and the gateway the same access file. Each reads a change within about half a second, and the stricter of the two holds meanwhile. Without `--access-file` the gateway learns of a change only from `hw-core`, so data that already waits for a slow client can still reach it after its right has ended.
    - The connection between the gateway and `hw-core` is not encrypted and carries the tokens. Run both on one computer, or use a protected network.
    - `/metrics` counts `private_sessions_total` and `private_failures_total`. The log names the user for each private connection.
  - **Speed:** Clients get at most one write every 5 ms, with everything that came meanwhile. `--client-threads` (2) is how many threads serve them; each uses at most one processor core, and a new client goes to the one with the fewest.
  - **Screens and programs:** Values and books come every `--default-interval-ms` (100), and a client can ask for at least `--min-interval-ms` (50). `--fast-for USER` lets a user of the access file ask for down to `--fast-interval-ms` (5); repeat it for each, or give `--fast-for '*'` for all clients. A user who loses this keeps the interval of the subscriptions made before. Fast clients cost the most, one write each every 5 ms.
  - `/healthz`, `/readyz` (200 once the state of the hub has arrived) and `/metrics` are on `127.0.0.1:7491` without a login.
  - **Load test:** `scripts/load-gateway.sh 200 500 1000` starts the hub, simulated data and the gateway on this computer, connects that many clients and prints what it costs. Nothing leaves the computer. The head of the script lists the settings: other subscriptions, clients that never read, users with rules that change during the test, or private data for each user. It fails if a client gets what its user may not see, gets an incomplete book, or is closed without reason; if clients that read well lose trades, get less than 80% of the values and books or 95% of the trades that they are owed, or wait longer than half a second (`MAX_DELAY`) for more than one of 100; and if anybody lacks the last change after the data has stopped. What is owed comes from `hw-core` itself. The delay of a value counts from the first change that the client did not see yet. Slow clients take 80 KB a second and have a limit of their own: 99 of 100 of their values and books may wait one and a half times as long as their lines need (`slow_need_ms` in the result), or `MAX_SLOW_DELAY`. The line needs the time for what is queued already, 64 KB each in the gateway and in the system and what the system of the client keeps, and for twice the size of all its values and books, because half of the line can belong to trades. With private data it is four times, because that can have half of the line first. This also holds for private values, whose changes have no time of their own and count from the last trade before them, and for values and books that did not come at all. Their trades have no limit, because up to 1 MB of them is queued before any is left out. A client that is cut off in the middle of a message because the rules changed connects again, as in [chapter 4](04-protocol-and-rbac.md). Delays compare the clocks of one computer, and the clients use its processor too, so compare only runs on the same, otherwise idle computer. In the normal mix the traders and programs ask for 5 ms, which they get only with `GATEWAY_ARGS="--fast-for *"`.
- **Full rings:** If `hw-core` does not empty a ring in time, the crypto adapters keep up to 65,536 records and send them later in order. If that is not enough, they start over once `hw-core` reads again, so books and values are right again. The trades that found no room are lost.

- **VM vs. Bare-Metal:** Set `idle_strategy = "spin_then_yield"` on VMs and `"busy_spin"` with isolated CPU cores and `/dev/shm` rings on bare metal.
- **Atomic Warm-Start Snapshots:** `hw-core` periodically writes `registry.snap` (TOML) and `lvc.snap` (binary + `xxh3_64` checksum). On restart, exact `InstrumentId`s are preserved and live feeds start marked `STALE` until their adapters reconnect.
- **Restarting `hw-core`:** The adapters in this repository notice it within about a second and start over by themselves. An adapter without the `ring_replaced()` check must be restarted after `hw-core`. The ring directory must allow `hw-core` to create and rename files.
- **Liveness Watchdog:** If an adapter's SHM heartbeat stalls for >3 s, `hw-core` automatically marks all of that adapter's instruments `STALE` and broadcasts a `Status` frame to connected sessions.
- **Lost exchange connection:** The crypto adapters mark all their instruments `STALE` when a websocket to the exchange is lost. `hw-adapter-binance` has a connection for every 25 symbols and marks only the symbols of the lost one. This is noticed at once if the connection is closed, and after up to 55 seconds if nothing arrives any more. After the reconnect each instrument is `ONLINE` again once its order book has arrived. Until the first connection everything is `STALE` too.
