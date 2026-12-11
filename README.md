# clickhouse-tool

Command-line tool for browsing OpenTelemetry logs, metrics and flow records
stored in ClickHouse. It talks to ClickHouse over the native protocol
(port 9000) or HTTP (port 8123).

`clickhouse-tool` provides commands (`logs`, `metrics`, `flows`, `hosts`,
`services`) for browsing OTel-shaped data, plus low-level verbs (`query`, `list`,
`lift`, `config`) for direct inspection of any table. Output renders as a
table, JSON, NDJSON, or the compact TOON format, with pinned typed exit
codes for scripting.

## Install

```
pip install clickhouse-tool[native]   # native protocol (port 9000)
pip install clickhouse-tool[http]     # HTTP protocol (port 8123)
pip install clickhouse-tool[all]      # both
```

## Configuration

Copy `config.example.toml` to `./clickhouse-tool.toml` or
`~/.config/clickhouse-tool/config.toml` and fill in a profile for your
cluster. See that file for the full set of options.

Three optional profile keys set the `flows` defaults: `flow_delay` (a duration such as `25m` or
`4h`) for `--delay`, `flow_interval` (seconds, above 0) for `--interval`, and `flow_slowdown`
(`N`, `1/N` or `aR`) for `--slowdown`, which applies only with `--replay`. Order: the
command-line flag, then the profile key, then the built-in value (`4h`, `10` s). A bad value
is a config error naming the profile and the key.

Three more keys do the same for `logs --replay`: `log_delay` (a duration) for `--delay`, `log_interval`
(seconds, above 0) for `--interval`, and `log_slowdown` (`N`, `1/N` or `aR`) for `--slowdown`.
They apply only with `--replay`; a flag still wins.

The keys `log_fetch_slice`, `log_buffer`, `log_buffer_rows` and `log_max_lag` (and the same four
with `flow_`) set `--fetch-slice`, `--buffer`, `--buffer-rows` and `--max-lag` for `--replay`.
Order: the flag, then the key, then the built-in default.

## Commands

`logs` queries log rows. Filters: `--host/-h`, `--service`, `--namespace`
(both repeatable, comma lists, `*` wildcards), `--source` (same rules; matches the
`source` column: namespace, docker container, Windows channel or log source), `--container`,
`--level/-l` or `--severity` (at or above a name or 1-24), `--time-range/-t` (e.g.
`15m`, `2h`, `1d`), `--search/-s`. Shape: `--limit/-n`, `--sort`
(e.g. `@timestamp:desc`), `--count`, `--full` / `--raw` (every column,
nested output). Follow: `--follow`, `--interval`, `--by-event-time`.
Replay: `--replay`, `--delay`, `--slowdown`.
Display: `--format/-f` (`table`, `json`, `ndjson`, `toon`), `--utc`,
`--include-future`, `--wrap`, `--no-glyphs`, `--full-timestamps`.

`query "SQL"` runs raw SQL (or reads it from stdin). `--param name=value`
binds a named parameter, repeatable, to `{name:Type}` (for example
`{tbl:Identifier}`, `{days:UInt32}`) or `%(name)s` in the SQL. `--utc` renders `DateTime` values in
UTC. In `json` and `ndjson` output a repeated column name keeps its first
spelling and the later ones become `name_2`, `name_3` (`SELECT a, a` gives
`a` and `a_2`).

Every command takes `--profile` (named connection profile), `--format/-f`
and `--verbose/-v`. Other commands: `hosts`, `services`, `list`, `lift`,
`tables`, `config`, `flows`, `facets`, and the `metrics` group.

`logs --replay` plays the stream back shifted by `--delay` (default `4h`, the `-t`
durations); `--follow --replay` means the same. A fetcher thread reads the window
`[start, end)` of replay time, `--interval` seconds wide (at least 5), and queues the rows
in a buffer. The main thread plays them (see "Replay buffer and player" under Flows). By
arrival time, the default as in `--follow`, a window is over `InsertedAt` ordered by
`InsertedAt, Timestamp`. A window that returns the 5000-row cap continues after the last
`(InsertedAt, Timestamp)`; rows equal in both columns at a page boundary can be skipped, as
in live `--follow`. Insert time defines the order, so no row arrives late. `--by-event-time`
windows over `Timestamp` instead, and once a minute prints
`*** N rows arrived after their playback time and were skipped ***` on stderr for rows
inserted in the last 70 s whose `Timestamp` is already behind the window. A table without
`InsertedAt` replays by event time, with a note. All filters work; `-n` is rejected. The
time column still shows the event `Timestamp`. A terminal gets one dim stderr line with the
start time, delay and speed.

`--slowdown` takes `N` or `1/N` (`N` of 1 or more: 1/N speed, falls behind real time) or
`aR` (`R` above 0: every row in order, at most `R` rows a second; see "Adaptive replay" under
Flows). `--buffer SECONDS` (default 300, 5 or more) sets the look-ahead. Slow motion needs recorded
rows, so `--slowdown` without `--replay` replays from 5 minutes back. `-t` sets the
start-back when `--delay` is not given; both together are rejected, and `--delay` alone
needs `--replay` or `--slowdown`.

```
logs --replay --delay 1h
logs --slowdown a5
logs --slowdown 8
logs --replay --delay 30m --slowdown 1/4 --by-event-time
```

## Metrics

`metrics names` lists metrics with unit, kind (`gauge` or `sum`), datapoint
count, distinct series and last-seen time. `metrics status NAME` gives
min/max/avg/stddev, `metrics values NAME` the raw datapoints (`--follow`
polls for new ones), and `metrics histogram NAME` time-bucketed stats.
`NAME` is an exact metric name or a dotted stem.

`metrics values --follow` without `NAME` follows every metric. Each poll
prints only the newest `--max-per-poll` rows (default 200), oldest first,
then a dim line with the count of rows not shown (`100000+` when capped).
Narrow with `--host`, `--service`, `--kind` or a name. `values` without
`--follow` needs `NAME`; `--max-per-poll` is rejected when `NAME` is given.

`metrics latest [NAME]` prints one row per series (metric, host, service,
attributes and resource attributes): its newest value in the window (`-t`,
default 15m). Rows are ordered by metric, host, service, attrs and capped by `-n` (default 200).
`latest --follow` re-runs the query every `--interval` seconds (default 10)
and redraws it under an `updated HH:MM:SS UTC, N series, window T` line:
a terminal is cleared first, a pipe gets blank-line-separated blocks, and
`json`, `ndjson` and `toon` print one block per refresh with no header.

`--rate` on `latest` and `values` shows per-second rates of monotonic sum
counters, with unit `<unit>/s`. Cumulative sums use the change since the
previous sample of the same series; a drop counts as a counter reset, so the
new value is taken from 0. Delta sums use value over `TimeUnix - StartTimeUnix`.
Gauges and other sums are skipped, with a count on stderr. `--rate` does not
combine with `values --follow`.

`--kind gauge|sum|all` picks the `otel_metrics_gauge` and `otel_metrics_sum`
tables. `names` and `values` default to `all`. `status` and `histogram`
default to `gauge`, because stats of raw cumulative sum counters mislead.
With `all`, `status` and `histogram` add a `kind` column. With `all`, a
profile that lacks one of the tables gets a stderr note and the other table
alone; an explicit `--kind` for a missing table is still an error.

`values` shows `unit` and `attrs`, the attributes as sorted `key=value`
pairs. On a terminal `attrs` is last and fills the remaining width; pass
`--no-attrs` to drop it (piped table output omits it unless `--attrs`).
`json`, `ndjson` and `toon` always carry every field in full; `toon` writes a
map as sorted `key=value` pairs (a value with spaces is quoted), `json` keeps an object.

The host comes from `HostName` when the table has it and it is set, else
from the `host.name` resource attribute; `--host` matches the same value.

## Flows

`flows` shows network flows from the typed table `flowlogs.flow_log`. The table
is the profile field `flow_table` (default `flowlogs.flow_log`, one per profile;
a bare name lives in the profile database). The default format is `table`:

```
TIME      SRC                           DST                       P  S     PKTS  FLAGS     VP   IF / CLOUD
09:41:02  192.0.2.39:60565          ->  198.51.100.10       📃🔒  ⇄  .        2  SA        🌐   1→2
09:41:02  [2001:db..e2:bea9]:60564  ->  2001:db8:6bc0::10   📃🔒  ⇄  ▂       12  SAF       5240 1→2
09:40:51  203.0.113.7:42613         ->  203.0.113.9:3397             ⇄  █        1  S         aws  apps          ⚪  ⇣  🔌0abc
09:40:30  🏠191:41561               ->  🌐                    📇  ⇢  .        1  -         🌐   1→2
```

Pairing: a flow and its reverse (same protocol, source and destination address and port swapped)
print as one line, on by default. The arrow becomes `⇄`, size shows one glyph for each direction
(out then back), packets show `out/back` (`2/1`), flags show `out/back` (`SR/SA`) only when the sides differ and once when equal (`SA`), and the time,
endpoints and tail come from the flow that started first. A flow waits for its reverse in a sliding
window of flow start times, `--pair-window SECONDS` wide (default: 1/4 of `--interval` but at least 1 s with `--follow` and `--replay`, e.g. 1 s at 3 s and 2.5 s at 10 s; 60 for one-shot queries; fractions allowed; start times have 1 s resolution, so a smaller window never pairs flows that start in neighboring seconds); when it ages out it prints
alone as before. ICMP pairs ignore the type and code. With `--follow`, pairing is a constant delay: every line prints `--pair-hold`
seconds (default 15) of real time after it arrived, merged if its reverse arrived meanwhile and alone, as
with `--no-pair`, otherwise. The hold is wall-clock age, not a number of polls, so a reverse
that the loader delivers 5 to 15 s later still merges. The output rate equals the input rate, shifted by the hold;
nothing waits behind another flow. The first line appears one hold after start. Ctrl-C prints
every waiting flow. `--follow` also remembers printed flows for 60 s. A reverse that arrives after
its flow printed alone prints as one pair line with that flow's first side (the lone line
stays above it). An exporter that re-sends a printed 5-tuple with the same start time (long sessions repeat
every 15 to 60 s) prints one short line like the original but with `🔁` in the arrow cell, so the
columns do not move; a repeat of both sides of a printed pair pairs again as a normal pair line. The
legend line explains `🔁`. A reverse that arrives later than the hold and 60 s, or from another
exporter's cycle, can still print alone. `--no-collapse` turns off the repeat line and `--no-pair`
the late pairing. With `--replay` flows pair on the fetch side, before the replay buffer: a
flow waits in the fetcher until the fetched time passes its window (a reverse in the next fetch
still pairs), then enters the buffer as one row. The buffer, the skip counts and the `--slowdown aR`
limit of R rows a second all count a merged pair once, so a drop removes whole conversations
and not halves. The window default is 1/4 of `--interval`, at least 1 s; `--pair-hold` and the 60 s memory do not apply;
a flow with no reverse in the window is passed on alone. One-shot queries merge within
the window of start times. `--no-pair` turns pairing off, and `json`, `ndjson` and `toon` are
never merged. Size (2 cells), packets (9 cells) and flags (9 cells) have the same width on every
line, so a pair (`1.2k/3.4k`, `SAF/SA`) keeps all columns aligned.

Collapse (on by default, `--no-collapse` turns it off) first sums repeated rows of one 5-tuple
(protocol, source, source port, destination, destination port, direction as exported) whose start
times lie within `--pair-window` of the latest repeat: packets and bytes add up, TCP flags are
OR-ed, the start time is the earliest. A session exported every few seconds then shows as one
line, and a pair shows each side's totals. Collapse and pairing share one holding store: in
`--follow` repeats join a held line during its wall-time delay, in `--replay` before the buffer
(buffer, skip counts and `--slowdown aR` count the collapsed row once), and one-shot within the
window. It works with `--no-pair`; `json`, `ndjson` and `toon` are never collapsed. The number of
merged records is kept in the row (`records`) and not shown, so the columns do not move.

Columns have fixed widths and the numbers align right: time (flow start time, local, `HH:MM:SS`
under the `short_time_tolerance_s` rule of `logs`), source and destination
`addr:port` (24 cells; IPv6 as `[addr]:port`; a well-known port shows as an emoji
instead of the number, flush right with no colon and no brackets: `203.0.113.10`, spaces, `📃🔒` at
the right edge; a longer address is cut in the middle and keeps the port, `--full` keeps it whole), protocol as one glyph under `P` (`⇄` tcp, `⇢` udp, `⊚` icmp, `◉` icmp6, `?` any other),
size as one bar glyph under `S`, from the sampling-adjusted bytes in decimal units: `.` (dim) under 1 KB,
`▂` 1 KB to under 10 KB, `▅` 10 KB to under 1 MB, `█` (bold) 1 MB and up, `-` when unknown, packets
(plain under 1000, then `k/M/G` with one decimal only under 10: `1.2k`, `18k`, `1.2M`), TCP flags as letters in `S A F R P U` order (an exact set of `S`, `SR`, `SA` or the four letters `S A F P` is one emoji instead: 🌱 SYN only, an unanswered probe; ⛔ refused; 🤝 accepted; 🏁 whole session), then a free-width
tail: `<vp> <in>→<out>` interfaces (`-` when empty) for a sampler row, else the cloud tail
(below). ICMP rows show no port.
Cloud tail, fixed-width fields with two spaces between: cloud (3 cells), account name (12), action
(2: `⚪` ACCEPT, `🚫` REJECT), direction (2: `⇣` ingress, `⇡` egress), then the interface: `🔌` and the last
4 characters of an `eni-` id (`eni-0627977e6816e861f` is `🔌861f`), else the vpc id; `-` for an empty
or other value. The glyphs are constants at the top of `formatters/flowline.py`.
Account names come from `account_names.toml` (a generic example ships in the package; yours goes in
the tables directory, see "Lookup tables" below; a malformed file is an error naming it). To add an
account, add a line `"<account id>" = "<name>"` (at most 12 cells) under `[accounts]`; an id not
listed shows as is, and GCP project names show as they are. The `json`, `ndjson` and `toon` output keep ids and words.
The `VP` (vantage point) column is the exporter, the device that saw the flow, in 4 cells.
A table maps the exporter address to an emoji; an address not in it shows its last 4
digits (separators dropped: `192.0.2.240` is `2240`), and no exporter shows `-`.
An entry wider than 4 cells is cut to fit. To add a device, add a line
`"<exporter address>" = "<emoji>"` to `vantage_points.toml` in the tables directory.
Port emoji: `443` 📃🔒 `80` 📃 `53` 📇 `22` 👤 `123` 🕐 `67`/`68` 🎫 `25`/`587`/`993` 📧 `3260` 📦
`445`/`137`/`138`/`139` 📁 `3389` 🪟 `6443` 🚢 `4317`/`4318` 📡 `5228`/`5223` 🔔
`1883`/`8883`/`6666`/`6667` 💡 `5353` 🔍 `546`/`547` 🎫 `4500` 🔐 `3478` 📞 `17500` 🔄 `514` 📜 `2055` 🌊
`161` 📊 `33434` 🧭 `32412`/`32414` 🎬 `5432` 🐘 `27017` 🍃 `6379` ⚡ `5672` 🐇 `2181` 🦓 `4222` 📨
`9090` 📈 `9093` 📟 `13133` 💓 `10250`/`10251` 🚢 `8080`/`8000`/`3000` 📃 `8443` 📃🔒 `1433` 🧮 (SQL Server) `9000` 🟨 (ClickHouse native); other ports show the number. To add a port, add a
line `<port> = "<emoji>"` to `port_emoji.toml` in the tables directory (use emoji that are 2 cells wide each). `--port` and the `json`, `ndjson` and `toon` output keep numbers.
Legend: while `flows --follow` or `--replay` streams a table on a terminal, a legend of dim lines
appears every 60 real seconds (`LEGEND_INTERVAL_S` in `formatters/flowline.py`), only if rows were
shown since the last one. It is a random sample of up to 16 of the symbols shown in that minute (column
glyphs such as `⇄=tcp`, `.=<1K`, `⚪=accept`, and the emoji of the vantage, address and port tables), as
`symbol=name` pairs on at most two lines of 8, each starting with `legend:`, then a third `flags:` line that always follows and names 🌱 ⛔ 🤝 🏁 and the letters `S` SYN, `A` ACK, `F` FIN, `R` RST, `P` PSH, `U` URG. A numbered family (`🔗9`,
`🔗1`) counts once. Each of `vantage_points.toml`, `ip_aliases.toml` and `port_emoji.toml` has an
optional `[names]` section, `"<emoji>" = "<name>"`, last in the file, that feeds the legend; an emoji
used by several keys needs one name, and an emoji without a name shows as `emoji=?`. Each line is cut
to the terminal width with `…`. `json`, `ndjson`, `toon` and a pipe never get it.
Address aliases: the SRC and DST cells show a known address as an emoji, from `ip_aliases.toml`.
The package ships a small example; your own entries go in the tables directory.
`[hosts]` maps an exact address to an emoji that replaces the whole address (`"192.0.2.10" = "🍏"`
shows `🍏` with `📃🔒` at the right edge). `[cidrs]` maps a network in CIDR notation (IPv4 or IPv6)
to an emoji that replaces the whole address; the most specific network wins and an invalid entry
is skipped with a warning. `[networks]` replaces only the network bits and keeps the host part:
IPv6 shows the emoji and the last 4 hex digits (`"2001:db8:100::/48" = "🏢"` shows 2001:db8:100::77aa
as `🏢:77aa`; with a numeric port, `[🏢:77aa]:49153`); IPv4 shows the host octets (198.51.100.9 in
`198.51.100.0/24` shows as `🏢9`). Between `[cidrs]` and `[networks]` the longest prefix length
wins, a tie goes to `[cidrs]`. `[prefixes]` maps an address prefix, written without its trailing
dot, to an emoji that replaces the prefix and keeps the rest (`"192.0.2" = "🏠"` shows 192.0.2.141
as `🏠141:49153`). A prefix matches only up to a `.` or `:` (192.0.2 does not match 192.0.20.1),
the longest prefix wins. Precedence: exact host, then the longest CIDR or network, then prefix.
IPv6 prefixes work the same way, an address matches however it is spelled, and a `%zone` suffix
is ignored. The cell stays 24 cells wide; `[ ]` surround an address only while it still contains
`:`. `--src`, `--dst` and the `json`, `ndjson` and `toon` output keep real addresses.

Number rule: a value may be an emoji followed by ASCII digits, the last IP digit by convention
(`192.0.2.2` is `🔗2`). The digits add cells, so `🔗2` is 3 cells and the 4-cell VP column pads it.
`[names]` names the base emoji once, as a plain name.

Lookup tables: the four files `ip_aliases.toml`, `vantage_points.toml`, `port_emoji.toml` and
`account_names.toml` ship with generic examples (documentation addresses, public DNS, fake account
ids). Your own tables go in `~/.config/clickhouse-tool/tables/` under the same file names, or in the
directory named by `CLICKHOUSE_TOOL_TABLES_DIR`. The loader reads the bundled file, then the user
file, and merges them section by section: a user key replaces or adds to the bundled key. A missing
directory or file is fine. A malformed user file, or a value that is not one or two single-code-point
2-cell emoji (no variation selector), is an error naming the file and key (config error, exit code 3). An emoji named differently in two user files is also an error. `clickhouse-tool config tables`
lists the bundled and user files read and their entry counts.
Bytes and packets are multiplied by `sampling_rate` only when it is above 1.
`json`, `ndjson` and `toon` carry every column plus `adjusted_bytes`.

Window: `-t/--time` (default `15m`) selects rows that were loaded in the last N,
newest start time first, `-n` rows (default 20). Rows reach the table after the flow
ended: on-premises exporters within about 20 minutes, AWS within about 30, GCP up to 2.5 hours. So the
query also bounds `start_time` to the window plus 3 hours; that prunes partitions
and a row older than that is not shown.

Filters, all repeatable or comma lists: `--src` and `--dst` (an address, a `*`
wildcard, or a CIDR prefix such as `10.0.0.0/8` or `2001:db8::/32`), `--port`
(source or destination), `--proto` (name or number), `--exporter`, `--action`
(`ACCEPT`/`REJECT`), `--cloud` (`onprem`/`aws`/`gcp`), `--account`, `--direction`
(`both`/`ingress`/`egress`), `--min-bytes` (after the sampling rate). A CIDR list
cannot also use `*`. Rows with status `NODATA` or `SKIPDATA` have no addresses and
are hidden; `--all-status` shows them. An internet flow can appear from both the
firewall and the switch, so filter with `--exporter` to count it once.

`--follow` polls every `--interval` seconds (default 10) for rows loaded since the
start, oldest load first, ordered by `loaded_at`, then `start_time`, then a row hash, so a
big batch loaded in one second prints in flow-time order and a second with more than
one batch of rows is not skipped. A poll waits until a second is 2
seconds old. The header prints once. The AWS and GCP tables refresh about every
10 minutes, so `--follow` on those prints in bursts. A poll slower than 10 s
prints a `***** query slow *****` line.

`--replay` plays the flows back by flow time (`start_time`), `--delay` behind real time
(it implies `--follow`; `--follow --replay` means the same). All the filters work.
`--delay` takes the `-t` durations (`45m`, `2h`, `1d`), defaults to `4h`, must be above zero
and needs `--replay`; `-n` is rejected. The profile keys `flow_delay` (for `--delay`) and
`flow_interval` (for `--interval`, in `--follow` and `--replay`) replace those defaults, and
`flow_slowdown` sets the default `--slowdown`; a flag still wins. Why: the loader writes flows in batches (AWS about every
10 minutes, GCP hourly with skipped hours) and they lag real time by 10 minutes to 2.5
hours, so a live follow is empty for long stretches; a fixed delay is continuous. A terminal
also gets one dim stderr line with the start time of the replay.

Replay buffer and player (`flows --replay`, `logs --replay`, any `--slowdown`). A fetcher
thread walks flow time in half-open slices `[start, end)` of at most `--fetch-slice`
seconds (default 5, 1 or more, never above `--interval`), oldest first, with no `loaded_at`
condition. A slice that returns the 5000-row cap is halved and fetched again, down to one
second, which is then paged after its last row, so no row is skipped. Pairing runs per
slice. The fetcher reads only recorded data (2 s settle) and runs while the buffer holds
under `--buffer` seconds of display time (default 300); it stops at 120% of that and resumes below it
(`aR` differs, see below). The first slice starts at
`now() - --delay` and is fetched at once. With a fixed speed, rows wait in a buffer of at most 200000 rows. The
main thread shows each row at its deadline (late rows catch up in one write, no drift); the rows of one replay second share that second
evenly, and the first row shows as soon as it arrives. A slow query does not stall the
display while the buffer holds rows. If it runs dry, one dim stderr line `buffer empty,
waiting for data` prints per stall. A row loaded after its window was fetched is not shown:
once a minute a count of such rows loaded in the last 70 s prints on stderr, `*** N rows
arrived after their playback time and were skipped ***`.

Adaptive replay (`--slowdown aR`). The display prints the buffered rows oldest first, at most
`R` a second, and never a row newer than `now() - --delay`. A row is not dropped for being over
the rate. The fetcher reads every row up to that point, whatever the display does. Past it, the
fetcher reads ahead for `--buffer` seconds, until the rows not yet due fill a quarter of the
buffer. `--buffer-rows N` (default 100000, 100 or more) sets the buffer capacity; at 75% of it
the oldest half of the rows drops, with one marker line,
`[N rows skipped, HH:MM:SS to HH:MM:SS: buffer 75% full]`. A merged flow pair counts as one row.
A capacity near the 5000-row fetch page can drop rows that are not yet due, which leaves pauses.
A fetch outage skips no window: the fetcher reads it after the connection returns.

`--max-lag SECONDS` (replay) is off by default; 0 is off. With `aR`, when the oldest buffered
row is more than that behind `now() - --delay`, the oldest half drops, again if needed, with one
marker ending `over --max-lag]`. With a fixed speed, playback that far behind jumps to current
data and drops the backlog, with a `[replay reset: jumped ...]` line; after a fetch outage that
leaves the fetch cursor that far behind, the fetcher jumps too and prints
`[fetch resumed after N outage, window A to B not fetched]`.

`--reconnect-cap SECONDS` (`--follow` and `--replay`, default 180): how long to keep retrying a
lost connection, with exponential backoff of 1 s doubling to 30 s with about 20% jitter. A
dim line says `connection lost: reason, retrying (cap 180s)`, then `reconnected after Ns`.
After the cap the tool prints `gave up reconnecting after 180s` and exits 4. The first
connection at start is not retried: it fails at once. 0 turns retries off. Each replay fetch
query is limited to 90 s; one that runs longer is dropped and retried like a lost connection.

`--slowdown` (needs `--replay` for `flows`) has three spellings.

- `N` or `1/N` (`N` of 1 or more, default 1): a replay second lasts `N` real seconds, so
  `4` shows a quarter of the rate. The replay falls behind real time and skips nothing.
  When the buffer holds 3000 rows the fetcher stops; it resumes below 1500.
- `aR` (`a5`, `A10`, `a2.5`; `R` above 0): the clock keeps pace with real time and the
  display prints every row in order, at most `R` a second (see "Adaptive replay" above). On a
  terminal table a drop marker is a dim stdout line; with `json`, `ndjson`, `toon` or a pipe it
  goes to stderr only. At exit stderr gets `replay skipped NN rows in total` if any were dropped.

With a slowdown a terminal also gets one dim stderr line every 5 real minutes,
`replay lag +7m (playing 10:12:30, 32m behind now, started 25m behind)`. The banner names
the speed, `at 1/4 speed` or `at up to 5 rows/s`.

```
flows --replay --delay 25m --slowdown 4
flows --replay --profile stack --slowdown a10
flows --replay --profile stack --cloud aws
flows --replay --delay 30m --interval 5 --port 22
flows --replay --delay 1d -f ndjson --cloud gcp --action REJECT
```

## Log lines on a terminal

`logs -f table` prints one line per row, with no header or borders:

```
 🐢 14:18:55 🔔   win-ds5          Security       otelcol-edge       │ late warning
    14:20:52 ℹ    web-1            ingress-nginx  controller         │ HealthProbe
    14:21:03 🔥   db-1             pgbouncer-1    docker             │ login failed
```

Columns: marker, time, severity, host, source, service, message.

- Marker: 🐢 a row inserted late, 🔮 a row stamped in the future (`>` and `<` when piped).
- Severity from `SeverityNumber`: 🔬 TRACE, 🐛 DEBUG, ℹ INFO, 🔔 WARN, 🔥 ERROR, 💥💥 FATAL
  (`T D I W E F` when piped). `--no-glyphs` prints the words.
- Time is `HH:MM:SS` under `--follow` for a row from today or at most
  `short_time_tolerance_s` (default 28800, 8 hours) old; the full date otherwise,
  when piped, for an older row, or with `--full-timestamps`.
- Host without its domain; service without `.service`; source is the Kubernetes
  namespace, the container name, the Windows event channel, or the log source
  (`journald`, `syslog`). Long values keep their first 4 characters and their tail.
- The message is cut at the terminal edge; `--wrap` wraps it instead. Piped output
  prints the whole message on one line. Control characters print as `\xNN`.
- On terminals narrower than 100 columns the service, then source, then host
  columns are dropped.

Column widths can be set in the config under `[layout.widths]` (`host`, `source`,
`service`). `--full` and `--raw` keep the rich table, as do all other commands.

## Is it shipping

Four commands answer whether a source still sends data. Times print in UTC.

`sources` lists one row per source across logs, metrics and flows: rows, first and last seen,
rows a minute, age and a `GAP` flag. Last seen is the arrival time where the store has one
(logs `InsertedAt`, flows `loaded_at`), else `TimeUnix`. A source has a gap when its age is
over 3 times its own mean interval (at least 1m), or over `--stale` (default 5m) when the
interval is unknown. A flow exporter instead gets 3 times the median gap between its distinct
arrival seconds over `--lookback` (default 7d), with `--stale` as the floor, so an hourly batch
source is not flagged after minutes. A second query over `--lookback` also lists sources seen
earlier but silent in the whole window, with 0 rows and a `GAP` flag; `--lookback 0d` turns it
off. Logs and metrics history reads the `HostName` and `ServiceName` columns only, so it takes
about 10 to 25 s over 7d on a large store. Options: `--by host|service|exporter|scope`,
`--kind logs|metrics|flows|all`, `--filter TEXT`, `--sort age|rows|name`, `-n`, `--lookback`,
`-t/--since` (default 1h).

```
clickhouse-tool sources --by service -t 6h --filter otel --sort rows -n 20
```

`seen HOST` shows first and last sample in logs and metrics, the number of distinct metrics,
the top 10 by rows, services, collector versions (`ScopeVersion`), and flows when a host
address is an exporter. HOST matches the host name, host id, FQDN, `cloud.instance.id` or
EC2 Name tag, any case; `app-hub` also matches `app-hub.example.org`. With no match it prints
`no data for 'HOST' in the last 24h` and the 5 closest host names. Windows hosts report
under the OS hostname. Alias keys are read over the last hour only, to keep it fast.

```
clickhouse-tool seen app-hub -t 24h
```

`facets --service NAME` lists the attribute keys of one log service: `LogAttributes` (scope
`log`) and `ResourceAttributes` (scope `resource`), each with the number of distinct values
(`distinct`), the sampled rows that carry the key (`rows`) and the top 5 values with their row
counts (`top`, values cut to 40 characters). The counts cover the first `--sample N` rows
(default: 20000) of the window, read by a `LIMIT` subquery, so a busy service is a sample and
not a full scan. `-t/--since` sets the window (default: 1h), `--profile` and `-f` work as on the
other commands. With no rows it prints `no data for service 'NAME' in the last 1h` and the
5 closest service names. Keys come out by scope, then most rows first.

```
clickhouse-tool facets --service payments -t 6h --sample 5000 -f json
```

`flows exporters` lists each flow exporter: last arrival (`loaded_at`), last flow start, age,
ingest lag p50 and min (arrival minus `end_time`), rows a minute and the vantage name from
`vantage_points.toml`. The `gap` column says `silent` when the age is over the larger of
`--stale` (default 5m) and 3 times the exporter's median gap between arrival seconds over
`--lookback` (default 7d), or `lag` when the median lag is over 10 minutes. An exporter seen in
the lookback but not in the window is listed with 0 rows, its last arrival and `silent`
(`--lookback 0d` turns this off). Cloud rows have no exporter, so the cloud (`aws`, `gcp`)
names them.

```
clickhouse-tool flows exporters -t 1h --profile stack
```

`gaps` lists silent periods of a metric series, or of a host's logs with `--kind logs`:
host, service, metric, start, end and length. `--min` (default 5m) is the shortest silence,
`--sort length|time`, `-n` (default 50), `-t/--since` (default 24h). Flag `ongoing` marks
silence that runs to now; `window start` marks silence from the start of the window.

```
clickhouse-tool gaps --metric system.cpu.utilization --host app-hub --min 5m -t 24h
```

## Metric series and counter rates

`metrics series NAME --by ATTR` lists the values of an attribute for one metric with the
number of series and the last sample per value. `--like 'zfs.dataset.%'` replaces `NAME` with a
pattern. ATTR is an `Attributes` key, then a `ResourceAttributes` key, or `HostName`,
`ServiceName`, `ScopeName`. `--per-host` adds the host. `--keys` lists the `Attributes` keys
with distinct value and series counts (top 30). Options: `--kind gauge|sum|all`, `--host`,
`-n` (default 100), `-t/--since` (default 1h).

```
clickhouse-tool metrics series zfs.dataset.used --by zfs.dataset --per-host
```

`metrics rate COUNTER` shows, per group, the delta over the window (default 15m), the kept
seconds and the rate per second. Each series steps sample to sample; a step down is a counter
reset and that step and its seconds are dropped. With `--per COUNTER2` it shows
`ratio = delta(COUNTER) / delta(COUNTER2)` for the same host and attributes, blank when the
second delta is 0. `--by host|attrs|KEY` groups by host, by host and every attribute (default),
or by host and one attribute such as `device`, summing the rest. Disk time per operation, in
seconds:

```
clickhouse-tool metrics rate system.disk.operation_time --per system.disk.operations --by device
```

## CloudTrail

`cloudtrail` lists AWS CloudTrail events stored as logs (`log.source` = `cloudtrail` or `aws.cloudtrail`),
newest first: time (UTC), event (`service:method`), principal, resources, region, source
address and error code. The principal is the last ARN segment, else the invoking service, else
`user.name` (web identity and SAML users). Filters: `--instance ID` (in `aws.resources`,
`aws.request.parameters`, `aws.response.elements` or `aws.principal.arn`), `--principal TEXT`
(in `aws.principal.arn` or `user.name`), `--method NAME` (`%` makes it a pattern),
`--source SERVICE`, `--errors` (`aws.error.code` set), `-n` (default 100), `-t/--since`
(default 24h).

A window of 1h or less is one query. A longer window is read in time slices, newest first, one
query at a time, until `-n` events are found or the window ends. The output is that of one
query over the window. The first slice is 1h. Later slices widen or narrow so each query runs
for up to 15 s (less with a `query_timeout` under 60 s). A slice that reaches the server's time
limit is halved and retried; the command fails only when a slice of about 5 minutes still does.

A filter with few matches on a large table can take many slices. After 3 s a terminal shows on
stderr how far back the search is. Ctrl-C stops it, prints the events found (`ndjson` prints
them as each slice ends) and exits 130. Stderr then says
`incomplete result: N rows, complete back to <time> UTC`. A server or connection error after
the first slice keeps the events found the same way and exits with the error's code.

On a table sorted by `toStartOfFiveMinutes(Timestamp)` first, the server also reads each query
newest first and can stop at the limit.

```
clickhouse-tool cloudtrail --method 'Describe%' --since 6h -n 5 --profile stack
```

## Header line and errors

On a terminal, every data command prints one dim line on stderr first:
`profile=prod  store=host/db  table=otel_logs  time=Timestamp (local America/New_York)  window=-2h..now`.
It names the profile (`<profile> (<store_label>)` when the profile sets `store_label`), the host and database, the table,
the time column with its zone, and the window. The zone is `local <zone>` where the tool
formats the time (`logs` except `--full` and `--raw`, and the `flows` table view) and `UTC` where it prints the raw value
(metrics, `--full`, `--raw`, `flows` in `json`, `ndjson` and `toon`, and the health commands).
`logs --follow` shows `InsertedAt` when it follows by arrival.
Pipes and redirects get no line; `--header` forces it, `--no-header` hides it. Stdout stays clean.

`--since 2h` is the same as `-t 2h` on `logs`, `flows`, `metrics`, `hosts` and `services`. Giving both is a usage error.

A server error prints one line on stderr, `error: code 47: Unknown expression identifier ...`,
and exits with the usual code (10 for unknown column, function or table). For codes 47, 46 and 60
the line ends with `did you mean: a, b, c`, the closest real names from `system.columns`,
`system.functions` or `system.tables` (3 s limit; no hint if the lookup fails).
`-v` adds the full server message and the traceback.
`query` warns on stderr when an alias such as `AS first` may clash with a keyword.

## AWS settings for SSM secrets

A profile's `user` and `password` can point at AWS SSM parameters:
`password = { ssm = "/path/to/parameter" }`. The AWS profile and region
used for the lookup come from, highest first:

1. the SSM reference itself: `{ ssm = "...", aws_profile = "...", aws_region = "..." }`
2. the environment: `AWS_PROFILE`, then `AWS_REGION` or `AWS_DEFAULT_REGION`
3. the connection profile: `aws_profile` and `aws_region` keys
4. the top of the config file: the same keys

Each key falls back on its own. With nothing set, boto3's default chain
applies. A profile with `aws_profile` and `aws_region` needs no exported
AWS variables; the tool passes them to boto3 and sets no environment variables. `clickhouse-tool config` shows the values in effect and where
each came from, and an SSM failure names the profile and region it used.

## Usage notes

- When a profile's user or password comes from SSM, a dimmed `Getting credentials...` shows on stderr until the fetch ends. It is skipped when stderr is not a terminal.
- `logs -t 2h` shows rows stamped between two hours ago and now. Rows
  stamped in the future, from a host with a bad clock, are hidden unless
  you pass `--include-future`.
- `logs --follow` prints rows in the order they arrive in ClickHouse,
  using the table's `InsertedAt` column, so a row delivered late still
  shows up. Output trails the server clock by about two seconds. A table
  without `InsertedAt` is followed by event time instead, with a note on
  stderr; `--by-event-time` asks for that on any table. Polls run every
  10 seconds (`--interval SECONDS`); a full batch is followed by an
  immediate poll. Output is flushed after every poll, so
  `--follow | grep X` shows lines as they arrive.
- A row inserted more than `late_after_s` seconds after its event time
  (default 124), or stamped more than `future_after_s` seconds ahead of
  it (default 5), is flagged. `json` and `ndjson` output carry `lag_s`
  on flagged rows only; `toon` has a `lag_s` column that is `-` elsewhere.
  Both thresholds are top-level keys in the config file.
- `query "SELECT 1"` works from cron, CI and agent shells; stdin is read
  only when something was actually piped in.
- `query --utc` renders `DateTime` values in UTC. Without it the
  profile's `default_timezone` applies (ClickHouse 23.6 or later).

## Crash reporting

`clickhouse-tool` reports unexpected crashes to the maintainer's Sentry
project. Reporting is on by default.

A report is sent only when the tool hits a bug it did not anticipate.
Configuration errors, usage errors, failed connections, and rejected SQL
are not reported.

A report holds the stack trace, the tool version, the Python and OS
versions, and the command line reduced to command and flag names. It
holds no argument values, no passwords, no SQL text, no local variable
values, and no query history.

To turn it off, set an empty DSN in the config file or the environment:

```
sentry_dsn = ""                        # in the TOML config
export CLICKHOUSE_TOOL_SENTRY_DSN=""   # or per shell
```

To report to your own Sentry project, set either one to your DSN. The
environment variable wins over the config file. `clickhouse-tool config`
shows which DSN is in effect, with its key masked.

To check delivery, force one crash: `CLICKHOUSE_TOOL_FORCE_CRASH=1
clickhouse-tool config` raises at startup, reports it, and exits 1.


### Performance spans

With reporting on, each command also sends timing spans, so slow
queries and contention can be found. Spans carry the scrubbed SQL shape,
the ClickHouse `query_id`, the profile name and the `run_id`; they never
carry argument values or passwords. A command is one `cli.command`
transaction; `--follow` and `--replay` send one `cli.poll` or
`cli.fetch` transaction per iteration. Child spans are `cli.connect`,
`cli.schema`, `cli.query`, `cli.sleep`, `cli.pair`, `cli.render` and
`db.query`.

Events (`cli.stall`, `cli.purge`, `cli.skip`, `cli.reset`, `cli.fetch_gap`, `cli.reconnect`) mark buffer
runs dry, purges, drop markers, replay resets, fetch outage jumps and reconnect outcomes. `cli.play`
once a minute sums up playback. Every event carries the tags `run_id`, `profile`, `delay`,
`slowdown`, `interval` and `fetch_slice`.

A `db.query` span holds the statement with every literal replaced by
`?`, the table, row count, elapsed time, the ClickHouse `query_id` and
a `slow` tag. Argument values and SQL parameters are never sent.
Queries slower than `slow_query_s` (default 2) are tagged slow:

```
slow_query_s = 2                       # in the TOML config
export CLICKHOUSE_TOOL_SLOW_QUERY_S=2  # or per shell
```

An empty DSN turns the spans off too.

## License

MIT, see `LICENSE`.
