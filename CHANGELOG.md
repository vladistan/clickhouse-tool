# Changelog

## 0.4.2 - 2026-12-10

### Changed

- `--output json` and `--output toon` with no result rows also print `no rows` to stderr. Stdout is unchanged. `ndjson`, follow and replay modes still print no note.

### Fixed

- `query --param` binds `{name:Type}` placeholders, including `Identifier`, on the native transport. Before, the server answered `Substitution ... is not set`. `%(name)s` placeholders work as before.
- `query` accepts SQL whose text starts with `--`, such as a leading comment. A lone mistyped option word such as `--parm` still fails with `no such option`.

## 0.4.1 - 2026-12-06

### Changed

- `cloudtrail` reads a window over 1h in time slices, newest first, one query at a time, until `-n` events are found. Slices start at 1h, adapt to the query time, and halve when one reaches the server's time limit. Long windows that failed at the time limit can now finish. Ctrl-C or an error after the first slice prints the events found and says how far back they are complete.

### Fixed

- `cloudtrail` orders by the five-minute bucket, then by time. On a table sorted by `toStartOfFiveMinutes(Timestamp)` the server reads newest first and can stop before it reads the whole window. Output order is unchanged.
- `cloudtrail` shows `user.name` as the principal when a row has no principal ARN and no invoking service, as for web identity and SAML users. `--principal` also searches `user.name`.
- `cloudtrail --instance` also searches `aws.response.elements` and `aws.principal.arn`, so it finds launch events and calls the instance makes itself.

## 0.4.0 - 2026-12-04

### Added

- `--version` prints the tool version.
- `--buffer-rows N` for `flows --replay` and `logs --replay` (default 100000): the buffer capacity with `--slowdown aR`. At 75% of it the oldest half drops, with one marker line.
- Profile keys `log_fetch_slice`, `log_buffer`, `log_buffer_rows`, `log_max_lag` and the same four with `flow_` set the matching replay options. A flag wins over the key, the key over the built-in value.
- Table output with no result rows prints `no rows` to stderr. Follow and replay modes and the machine formats print no note.

### Fixed

- `--host` with a short name such as `web1` also matches `web1.<domain>`. A name with a dot still matches exactly.
- `cloudtrail` also reads rows whose `log.source` is `cloudtrail`, not only `aws.cloudtrail`.

### Changed

- `--slowdown aR` prints every row in order, at most `R` a second, and drops rows only in blocks: at 75% of `--buffer-rows`, or past `--max-lag`. It no longer drops rows over the rate, samples bursts or jumps over a window after a fetch outage.
- `--max-lag` is off by default with `--slowdown aR`. With `aR` it drops the oldest half of the buffer in place of a jump to current data.
- The tool requires `sentry-sdk` 3.x. Sentry receives streamed spans in place of transactions. Spans from database and HTTP libraries are off.
- The `dev` extra installs both ClickHouse drivers, so `.[dev]` is enough to run the unit tests.
- Examples and help text no longer name a specific ClickHouse instance.

### Removed

- `--skip-note-every`. Each block of skipped rows prints its own marker.

## 0.3.0 - 2026-11-28

### Added

- Profile keys `log_delay`, `log_interval` and `log_slowdown` set the defaults of `logs --replay` (`--delay`, `--interval`, `--slowdown`). A flag wins over the key, the key over the built-in value.
- Profile key `flow_slowdown` sets the default of `flows --replay --slowdown`, with the same grammar. A flag wins over the key, the key over the built-in value.

- Lookup tables in the user's config dir: `~/.config/clickhouse-tool/tables/` (or `CLICKHOUSE_TOOL_TABLES_DIR`) holds `ip_aliases.toml`, `vantage_points.toml`, `port_emoji.toml` and `account_names.toml`. They are merged over the bundled files per section, so user keys replace or add to the bundled ones. A malformed user file or an invalid emoji is a config error naming the file and key. `clickhouse-tool config tables` lists the files read.
- Profile key `store_label`: shown after the profile name in the header, as `name (label)`.
- `--buffer SECONDS` for `flows --replay` and `logs --replay` (default 300, 5 or more): the fetcher keeps that many seconds of display time buffered ahead, starts at once and backs off at 120% of it. The row caps are replaced by a 200000-row memory cap; Sentry `cli.play` adds `buffer_ahead_s_min`, `fetch_rows_per_s` and `buffer_cap_hit`.
- `--fetch-slice SECONDS` for `flows --replay` and `logs --replay` (default 5): the fetcher reads slices of at most that span instead of the whole `--interval`, halves a slice that hits the 5000-row cap, and fetches ahead while under `--buffer` seconds of display time are buffered. The player prints all due rows in one write per tick and keeps deadlines after a late tick.
- Sentry `cli.play` transaction once a minute with lines printed, max and p95 gap, lateness, `starved_ticks`, buffer min and max, rows skipped and a `stutter` tag; follow polls record `print_gap_s`; fetches record `slice_split`.
- Sentry performance spans: a `cli.command` transaction per command, one `cli.poll` or `cli.fetch` transaction per `--follow` or `--replay` iteration, and `db.query`, `cli.connect`, `cli.schema`, `cli.query`, `cli.sleep`, `cli.pair` and `cli.render` child spans. Queries carry scrubbed SQL, row count, elapsed time, `query_id` and a `slow` tag (`slow_query_s`, `CLICKHOUSE_TOOL_SLOW_QUERY_S`, default 2 s); follow and replay record rows fetched and paired, buffer depth, purges, lag, pair queue and a `late_poll` tag. An empty DSN disables them.

- `--max-lag SECONDS` for `--replay`: past that lag playback jumps to current data and drops the backlog (`[replay reset: ...]`). Default 120 with `--slowdown aR`, off otherwise, 0 never jumps. After a fetch outage the fetcher jumps too and prints `[fetch resumed after N outage, window A to B not fetched]`. Sentry events `cli.reset` and `cli.fetch_gap`.
- `--reconnect-cap SECONDS` for `--follow` and `--replay` (default 180): a lost connection is retried with backoff of 1 s doubling to 30 s with jitter, with `connection lost ... retrying` and `reconnected after Ns` lines. At the cap it prints `gave up reconnecting after 180s` and exits 4. The first connection fails at once; 0 turns retries off. Sentry event `cli.reconnect`.
- Replay fetch queries time out after 90 s and are retried like a lost connection.
- Sentry events `cli.skip` and `cli.stall`, `cli.purge`; `run_id` and `profile` tags join `delay`, `slowdown`, `interval` and `fetch_slice` on every event.

- `flows` table: a flow and its reverse print as one `⇄` line with out/back packets, size glyphs and TCP flags (`2/1`, `SR/SA`; equal flags print once, `SA`). Flows match within `--pair-window SECONDS` (default: 1/4 of `--interval`, e.g. 0.75 s at 3 s; 60 for one-shot queries; fractions allowed). In `--follow` every line is delayed by that window and then printed at the normal rate, merged or alone, so output stays smooth; `--replay` pairs before the replay buffer, so the buffer, the skip counts and `--slowdown aR` count a merged pair as one row; size, packets and flags columns are 2, 9 and 9 cells on every line; `--no-pair` turns it off. Works with `--follow` and `--replay`; With `--follow`, Ctrl-C prints the flows still waiting. `json`, `ndjson` and `toon` stay unmerged.
- `flows` table: repeated rows of one 5-tuple (protocol, source, source port, destination, destination port) seen within the pair window collapse into one line; packets and bytes add up, TCP flags are OR-ed, the start time is the earliest. A long session exported every few seconds shows as one line; a pair keeps each side's totals. Collapse runs before the pairing and before the replay buffer, so buffer, skip counts and `--slowdown aR` count one row per conversation side. On by default; `--no-collapse` turns it off; `json`, `ndjson` and `toon` never collapse rows. The merged record count is kept in the row for formatters and not shown.
- `facets --service NAME`: attribute keys of a log service from `LogAttributes` and `ResourceAttributes`, with distinct value count, rows and top 5 values; `-t/--since` (default: 1h), `--sample N` (default: 20000).

- `cloudtrail`: AWS CloudTrail events stored as logs, with `--instance`, `--principal`, `--method`, `--source`, `--errors`; UTC time, event, short principal, resources, region, source address, error.
- `metrics series`: values of an attribute per metric with series count and last sample; `--by`, `--keys`, `--per-host`, `--like`, `--kind`, `--host`.
- `metrics rate`: window delta and rate of a counter, or the ratio of two counters' deltas with `--per`; `--by host|attrs|KEY`; counter resets drop that step.
- `--lookback` (default 7d) on `sources` and `flows exporters`: sources silent for the whole window are listed with 0 rows, and a flow exporter is silent only past 3 times its median arrival gap.

- `sources`: one row per source across logs, metrics and flows, with rows, first and last seen, rate, age and a gap flag; `--by`, `--kind`, `--filter`, `--sort`, `--stale`.
- `seen HOST`: first and last sample, top metrics, services and collector versions for a host matched by name, id or EC2 tag; the closest names when nothing matches.
- `flows exporters`: last arrival, ingest lag, rows a minute, vantage name and a silent or lag flag per exporter. `flows` is now a command group; its options are unchanged.
- `gaps`: silent periods of a metric series or a host's logs, including an open gap at the end of the window.
- `--since` on `hosts` and `services`.
- A dim header line on stderr for terminal output: profile (`<profile> (<store_label>)`), store, table, time column and zone, window. `--header` and `--no-header` override.
- `--since` as an alias of `-t/--time-range` on `logs`, `flows` and `metrics`; both together is a usage error.
- `did you mean: ...` on unknown column, function or table errors (codes 47, 46, 60), from the `system` tables.
- `query` warns on stderr about aliases like `AS first` that may clash with a keyword.
- Test that a profile with `aws_profile` and `aws_region` resolves its SSM password with no AWS environment variables.
- `flows`: a fixed-width table over `flowlogs.flow_log` with TIME as the flow start time.
- `flows` filters: `--src`, `--dst`, `--port`, `--proto`, `--exporter`, `--action`, `--cloud`, `--account`, `--direction`, `--min-bytes`, `--all-status`.
- `flows --follow` prints rows in arrival order by `loaded_at`.
- `flows --replay --delay` replays flows by flow time (default 4h) through a fetcher thread and a player with a 3000-row buffer.
- `--slowdown N`, `1/N` or `aR` on `flows` and `logs`: fixed slow motion, or a cap of R rows per second.
- A slowdown backlog purges to 1000 rows and prints `[NN rows skipped, HH:MM:SS to HH:MM:SS]`; a lag line prints every 5 minutes.
- `logs --replay`, `--delay` and `--slowdown` replay on the arrival basis, or by event time with `--by-event-time`; a bare `--slowdown` starts 5m back.
- `-n` is rejected with `flows --follow`, `flows --replay`, `logs --replay` and `--slowdown`.
- `flows` on a terminal prints a legend every minute: a random sample of the symbols shown in that minute, on at most two lines of 8.
- Local emoji tables in `formatters/`: `vantage_points.toml`, `port_emoji.toml`, `ip_aliases.toml` and `account_names.toml`, each with a `[names]` section.
- `logs` filters: `--service` and `--namespace` take repeated or comma-separated values and `*` wildcards; `--severity` is an alias of `--level`.
- `metrics latest` shows the newest value per series; `--rate` (also on `metrics values`) shows the per-second rate of monotonic sums.
- `metrics latest --follow` redraws a live view every `--interval` seconds (default 10).
- `metrics values --follow` without a name follows every metric and shows the newest `--max-per-poll` rows per poll (default 200).
- Config key `short_time_tolerance_s`.

### Changed

- The bundled lookup tables are generic examples (documentation addresses, public DNS, fake account ids). Move your own entries into the tables directory. The header no longer adds `(ClickStack)` by profile or host name; set `store_label` in the profile.
- `--slowdown aR` follows real time and prints the oldest due rows up to R a second; the other due rows of a tick are skipped, and one `[N rows skipped, HH:MM:SS to HH:MM:SS, in the last 15 s]` note sums them per window (`--skip-note-every SECONDS`, default 15, 1 or more; 0 prints none; flushed at the end and before a longer gap). A purge only drops rows already due, the fetcher counts future rows (up to `--buffer` seconds) when it backs off, and after a fetch delay late rows play without a skip. Sentry `cli.play` adds `due_backlog_max`, `future_depth_max_s`, `idle_with_future_ticks`, `player_wait_ms`, `wait_on_lock_ms`, `backpressure_wait_ms`, `deadline_slip_ms`, `write_ms`, `flush_ms` and `max_gap_at`; `cli.stall` and `cli.purge` events; every event carries `run_id` and the `delay`, `slowdown`, `interval` and `fetch_slice` tags.

- `flows --follow` holds every line 15 s of wall time (new `--pair-hold SECONDS`) instead of the pair window, and releases it by age, also while a poll runs, so a reverse delivered 5 to 15 s later by the next loader cycle still merges; output stays a constant delay. `--replay` is unchanged.
- The default pair window is 1/4 of `--interval` but at least 1 s with `--follow` and `--replay` (was 1/4, 0.75 s at 3 s, which never paired flows starting in neighboring seconds); `--pair-window` still wins.
- `flows --follow` remembers printed flows for 60 s. A reverse arriving after its flow printed alone prints as a pair line with that flow's first side; a repeat from the exporter of a printed 5-tuple with the same start time prints a short line with `🔁` in the arrow cell (no new column; the flags legend line explains it). `--no-collapse` and `--no-pair` turn these off; `json`, `ndjson` and `toon` are unchanged.

- `flows` table flags show one emoji for an exact `S` (🌱), `SR` (⛔), `SA` (🤝) or the set of `S`, `A`, `F` and `P` (🏁), each side of a merged `out/back` pair on its own; other sets keep their letters. The legend gains a third `flags:` line explaining them and `S A F R P U`.
- `logs --follow` polls every 10 s (was 2 s); `--interval` still sets it.
- `logs --follow` prints each poll's rows spaced over the interval and fetches the next poll while the current one prints.
- A follow poll slower than 10 s prints a `***** query slow: Ns *****` line above its rows.
- The time column shows `HH:MM:SS` for rows within `short_time_tolerance_s` of now (default 28800, 8 hours) and the full date otherwise (was: today only).
- `flows` endpoint cells put a port emoji at the right edge with no colon, and IPv4 network and prefix emoji drop the dot (`🏠191`, `🏢33.234`).
- Ctrl-C ends follow quickly and prints `^C received, exiting...`.
- A dim `Getting credentials...` line appears on a terminal while secrets are fetched from SSM.

- A server error prints `error: code N: first line` and exits with the usual code, no stack; `-v` adds the full message and traceback.
- Code 46 (unknown function) exits 10, like codes 47 and 60.
- `metrics latest` takes its 15m default from the command, so `-t` and `--since` can be told apart.

### Fixed

- Flow pairing failed when the display timezone was behind UTC; pairing now works on UTC times.
- `logs --replay` spreads bursty arrivals over the replay seconds, and `--slowdown aR` shows an even sample of a burst instead of its oldest rows.
- Known issue: some load-balancer flow rows show blank endpoint cells. The data is stored that way; the pipeline owner is informed.
- `query "SELECT a, a" -f json` and `-f ndjson` dropped the second column; a repeated name now keeps its first spelling and later ones become `a_2`, `a_3`.

- `-f ndjson` printed `col0`, `col1` for `query` and every command whose statement has no fixed column list (`metrics`, `hosts`, `services`, `list`); it now uses the result's column names.

- The header zone for metrics, `--full`, `--raw` and `flows` in non-table formats now says `UTC`; it said `server tz`, or `local` for raw `flows` and `logs --full` times.
- `--help` shows the default text of `-t`, `-f` and similar options; Rich markup had swallowed the brackets.
- `logs` arrival cursor and replay window use epoch seconds, so the server session timezone cannot shift them.
- `sentry-sdk` is limited to `>=2.50,<3`: sentry-sdk 3.x has no `start_transaction`, so tracing broke on a fresh install; the pin stays until tracing is ported to the 3.x API.

## 0.2.0 - 2026-11-06

### Changed defaults

- `logs --follow` prints rows in the order they arrive in ClickHouse, using
  the table's `InsertedAt` column, so late rows are shown instead of skipped.
  Output trails the server clock by about two seconds. Tables without
  `InsertedAt` keep the event-time cursor, with a note on stderr.
- `logs -f table` prints one line per row with a marker, time, severity
  glyph, host, source, service and message; no header or borders. `--full`
  and `--raw` keep the rich table, as do all other commands.
- `logs -t` windows end at `now()`; rows stamped in the future are hidden
  unless `--include-future` is given.
- `query` without `--utc` renders `DateTime` values in the profile's
  `default_timezone` (was the server zone).
- Unexpected crashes are reported to Sentry with the command reduced to
  command and flag names. Configuration, usage, connection and SQL errors
  are not reported. `sentry_dsn = ""` disables it.

### Fixed

- A log line containing square brackets such as `[/var/lib/data /]` no
  longer crashes table output or ends a `--follow` run.
- `--follow` output reaches a pipe as it arrives; `--follow | head` exits
  cleanly.
- `query "SQL"` works from cron, CI and agent shells with an open, unwritten
  stdin.
- `-f json` output no longer fails on `Date`, `Decimal`, `UUID` or IP values.
- The Sentry release tag matches the package version.

### Added

- `logs`: `--interval`, `--include-future`, `--by-event-time`, `--wrap`,
  `--no-glyphs`, `--full-timestamps`.
- `query`: `--utc`.
- `CLICKHOUSE_TOOL_FORCE_CRASH=1` raises at startup to verify crash reporting.
- Late and future-stamped rows: `lag_s` in `json`/`ndjson`/`toon` output and
  markers in the line layout; thresholds `late_after_s` (124) and
  `future_after_s` (5) in the config.
- Config keys `sentry_dsn`, `aws_profile`, `aws_region` (top level, per
  profile, and on an SSM reference as `aws_region`), `late_after_s`,
  `future_after_s`, `[layout.widths]`.
- `config` shows the Sentry DSN (masked), the AWS profile and region, and
  where each came from.
- SSM failures name the AWS profile and region used and their sources.

## 0.1.1 - 2026-09-18

Initial public release.
