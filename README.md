# crow

A small self-hosted cron job runner for a single user. Register shell commands with a
cron schedule over HTTP; crow runs them, records every run in SQLite and keeps their output.

> **There is no authentication**, and jobs run arbitrary shell commands as the crow user.
> Keep it on localhost (the default in the examples below) or put an authenticating
> reverse proxy in front of it.

## Run it

Docker:

```sh
docker compose up -d --build
```

Bare binary:

```sh
just build && HOST=127.0.0.1 ./build/crow
```

State lives in `DATA_DIR` (`/data` in the container, backed by the `crow-data` volume):
`crow.db` and one log file per run under `logs/<job id>/`. Back up that directory.

## Configuration

Environment variables (or a `.env` file in the working directory). See `.example.env`.

| Variable | Default | |
|---|---|---|
| `ENV_MODE` | `production` | `production` logs JSON to stdout, anything else logs text to stderr |
| `LOG_LEVEL` | `info` | |
| `HOST` / `PORT` | `` / `8080` | listen address |
| `DATA_DIR` | `./data` | database and run logs |
| `WORKERS` | `4` | concurrent runs |
| `QUEUE_SIZE` | `100` | runs waiting for a worker; further ticks are dropped |
| `JOB_TIMEOUT` | `1h` | per-run limit, the whole process group is killed |
| `MAX_LOG_BYTES` | `1048576` | output stored per run |
| `LOG_RETENTION` | `50` | runs kept per job |

## API

```sh
# register a job: 5-field cron, @hourly-style descriptors, optional CRON_TZ=Europe/Berlin prefix
curl -XPOST localhost:8080/jobs -d '{"name":"backup","schedule":"0 3 * * *","command":"tar czf /tmp/b.tgz ~/docs"}'

curl localhost:8080/jobs                      # list jobs
curl localhost:8080/jobs/<id>                 # one job
curl 'localhost:8080/jobs/<id>/logs?limit=5'  # most recent runs (default 10, max 100), newest first, with output

# change one or more of name / schedule / command; fields you leave out stay as they are
curl -XPATCH localhost:8080/jobs/<id> -d '{"schedule":"*/10 * * * *"}'

# pause / resume: a paused job keeps its schedule but never fires on its own (it can still be run by hand)
curl -XPOST localhost:8080/jobs/<id>/pause
curl -XPOST localhost:8080/jobs/<id>/resume

# run a job now, outside its schedule (202 once queued; 409 if it is already queued or running)
curl -XPOST localhost:8080/jobs/<id>/run

# delete a job: unschedules it, cancels a run in progress, removes its runs and log files
curl -XDELETE localhost:8080/jobs/<id>
```

Every job in a response has `status` (`scheduled` or `paused`), plus `last_run_status` and
`last_run_at` (`null` until it has run). Scheduled jobs also have `next_run_at` in UTC; paused jobs
have no such field.

A job never overlaps with itself: if a run is still going (or queued) when the next tick
arrives, that tick is skipped. Commands run with `/bin/sh -c` and get `CROW_JOB_ID` and
`CROW_RUN_ID` in their environment. On shutdown crow waits for running jobs, then kills them.
