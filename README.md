# target-solvimon

`target-solvimon` is a Singer target for [Solvimon](https://solvimon.com).

It loads records into Solvimon as metering events through
[`POST /v1/ingest/meter-datas`](https://docs.solvimon.com/api-docs/event-api/ingest/post-ingest-meter-datas),
up to 1000 events per call under a `meter_datas` key. Solvimon answers `201` echoing
the created meter data.

What the API enforces, beyond the event shape:

- **A customer per event.** Without a resolvable `customer_reference` the event is
  rejected with `RESOURCES_NOT_FOUND: The requested CUSTOMER could not be found`.
- **A reference of at least 10 characters.**
- **Timestamps at most 30 minutes in the future.**
- **Meter properties and values must match the meter**, including the allowed values
  of an `ENUM` property. Everything the meter marks required has to be present.

Build with the [Meltano Target SDK](https://sdk.meltano.com).

## Installation

Install from GitHub:

```bash
uv tool install git+https://github.com/ticketswap/target-solvimon.git@main
```

## Configuration

### Accepted Config Options

| Setting | Required | Default | Description |
|:--------|:--------:|:-------:|:------------|
| api_key | True | None | Solvimon API key, sent as the `X-API-KEY` header. Needs the `METER_DATA.INGEST` permission. |
| api_url | False | `https://test.api.solvimon.com` | Base URL of the Solvimon API. Defaults to the test environment; use `https://api.solvimon.com` to write billable events. |
| auth_token | False | None | Bearer token sent as the `Authorization` header, for deployments that require it on top of the API key. |
| platform_id | False | None | Solvimon platform ID, sent as the `x-platform-id` header. |
| timeout | False | 60 | Timeout of a single ingest request, in seconds. |
| max_retries | False | 5 | How often to retry an ingest request that failed with a rate limit, a timeout or a 5xx response. |
| backoff_factor | False | 2 | Exponential backoff factor between retries, in seconds. |
| event_id_field | False | `id` | Record field holding the event `id`. |
| derive_event_id | False | true | Whether to derive an event `id` for records that have none. Turn off to leave `id` out and let Solvimon identify events by `reference`. |
| event_reference_field | False | `reference` | Record field holding the event `reference`. |
| event_reference | False | None | Static event `reference` applied to every record, overriding `event_reference_field`. |
| event_timestamp_field | False | `timestamp` | Record field holding the event `timestamp`. |
| customer_reference_field | False | `customer_reference` | Record field holding the customer the event is metered against. |
| customer_reference | False | None | Static customer reference for every record, overriding the field. |
| meter_reference | False | None | Reference of the meter every event belongs to, added to each event. |
| meter_properties | False | None | Record fields to send as meter properties: a list of field names, or a mapping of property reference to record field. |
| meter_values | False | None | Meter values to build per record, keyed by value reference. See below. |
| action_field | False | None | Record field holding `create` or `replace`. A `replace` deletes the live event with the same `reference` before ingesting. Never sent to Solvimon. |
| extra_fields | False | `passthrough` | What to do with record fields that are not mapped to `id`, `reference` or `timestamp`: `passthrough`, `meter_properties` or `ignore`. |
| cost_prediction_path | False | None | Folder to write the cost prediction of every ingested event to, e.g. `s3://bucket/solvimon/cost_prediction`. See below. |
| sent_log_path | False | None | Folder to record every event Solvimon accepted in, e.g. `s3://bucket/solvimon/sent_log`, so a rerun skips events Solvimon already holds unchanged. See below. |

The SDK also provides `batch_size_rows`, `add_record_metadata`, `validate_records`,
`stream_maps` and schema flattening. A full list of supported settings and
capabilities is available by running:

```bash
target-solvimon --about
```

### How records become events

Every record is mapped onto one Solvimon event:

| Event field | Comes from |
|:------------|:-----------|
| `id` | `event_id_field`. When the record has no such field, a UUIDv5 is derived from the stream name and the record's key properties (or the whole record, if the stream has none). Derived ids are stable, so replaying a sync sends the same ids instead of double-billing. With `derive_event_id: false`, no `id` is sent at all. |
| `reference` | `event_reference` if set, else `event_reference_field`, else the stream name. |
| `timestamp` | `event_timestamp_field`, else `_sdc_extracted_at`, else the time of ingestion (logged as a warning, since billing periods depend on it). Datetimes, dates and epoch seconds are normalized to ISO 8601; naive datetimes are assumed to be UTC. |
| `customer_reference` | `customer_reference` if set, else `customer_reference_field`. Required by the API. |

`meter_reference`, `meter_properties` and `meter_values` build the rest of the event
from flat record fields:

```yaml
meter_reference: tickets
meter_properties: [country, event_name]      # or {country: country_code} to rename
meter_values:
  collected_payment: {amount_field: gross_amount, currency_field: currency}
  collected_payment_counter: {number: "1"}
  service_fee: {amount_field: fee_amount, currency: EUR}
```

Each `meter_values` entry is keyed by its reference in Solvimon and takes exactly one
of `amount_field` (paired with `currency_field` or a fixed `currency`), `number`,
`number_field`, `count` or `count_field`. A `*_field` reads the record; the bare form
sends a fixed value. Entries whose record field is empty are left out of the event
rather than sent empty, and a half-specified entry fails on startup instead of quietly
dropping a billable value.

Fields consumed this way no longer count as extras. The remaining record fields are
handled according to `extra_fields`:

- `passthrough` (default): sent as-is alongside the three fields above. Use this when
  the records are already shaped like Solvimon events, so that `customer_reference`,
  `meter_reference`, `meter_values`, `meter_properties` and friends reach the API
  unchanged. Use [stream maps](https://sdk.meltano.com/en/latest/stream_maps.html) to
  reshape records that are not.
- `meter_properties`: each remaining field becomes a
  `{"reference": <field>, "value": <value>}` meter property. Null fields are skipped
  and values are stringified, since the API only accepts string property values.
- `ignore`: dropped, sending only `id`, `reference` and `timestamp`.

`_sdc_*` metadata fields are never sent to the API.

#### Replacing events

Solvimon keeps the first event it gets per `reference` and stores a re-sent one as a
`DUPLICATE`, which isn't billed. To change an event, set `action_field` to a record field
holding `create` or `replace`. For each request, the target first calls
`POST /v1/ingest/meter-data/delete` with the `reference` of every `replace` record, then
ingests all events of the request. A delete answered with `404 RESOURCE_NOT_FOUND` (no live
event to replace) counts as done, so a `replace` also works for a reference Solvimon never
got. Records without the field, or with no value in it, are created; any other value fails
the sync. The API key then also needs the `METER_DATA.DELETE` permission.

A replacement that Solvimon refuses after its live event was deleted fails the sync instead
of being skipped, so the reference is never silently left without a live event. A batch that
repeats a reference alongside a `replace` also fails, since one request can't apply a create
and a replace of the same reference in order; repeats across batches are applied in order.

### Batching, retries and failures

Records are buffered per stream and sent in requests of at most 1000 events. Setting
`batch_size_rows` above 1000 buffers more records but still splits them across requests.

Requests that fail with `408`, `425`, `429` or a `5xx` are retried `max_retries` times
with exponential backoff, honouring `Retry-After`. A batch refused with `400`, `409`,
`413`, `422`, or a `404` naming `RESOURCES_NOT_FOUND`, is split in half and resent until
the refused events are isolated: each is skipped with a warning carrying the API error and
the event, and the rest is ingested. Anything else — auth errors, an unknown endpoint, and
anything still failing once the retries are used up — fails the sync with the status code
and the API error body.

### Cost predictions

With `cost_prediction_path` set, the target ingests with `?cost_prediction=true`, and Solvimon
answers with the predicted cost of each event. The events of every request Solvimon accepts are
written, as Solvimon returned them plus `_sdc_batched_at`, to one gzipped JSON lines file before
the next request is sent:

```
<cost_prediction_path>/predictions/<UTC write time>-<random id>.jsonl.gz
<cost_prediction_path>/pending/<stream>/<UTC write time>-<random id>.txt
```

A prediction Solvimon hasn't finished has `cost_prediction.status: PENDING`. Those event ids
are listed under `pending/<stream>/`, and at the end of every run the target looks each one up
with `GET /v1/ingest/meter-data/{id}`. Events with a final prediction are written as a new
`predictions/` file. Events still pending, or whose prediction Solvimon hasn't stored yet, are
listed again. Events Solvimon no longer has, or has deleted since, are dropped. A stream's
pending events are only looked up in runs that include that stream, and its folder name keeps
only letters, digits, `_` and `-`.

When loading, drop rows whose `cost_prediction.status` is `DUPLICATE`, then keep the newest
row per `reference` by `_sdc_batched_at`. A replayed event comes back as a duplicate, and would
otherwise replace its original prediction.

The API key also needs `METER_DATA.VIEW`. Install the `s3` extra to write to S3; any other
[fsspec](https://filesystem-spec.readthedocs.io/) URL, such as a local folder, works too.

### Reruns after a failure

Without `sent_log_path`, a run that fails partway and is rerun sends every record again, so
the events of the requests accepted before the failure arrive twice. With it set, the target
records each request Solvimon accepted before sending the next one:

```
<sent_log_path>/<api host>[-<platform_id>]/<stream>/<UTC write time>-<random id>.jsonl.gz
```

Each file lists event references with a hash of everything sent for them, action included.
On startup the target reads the log, keeping the newest entry per reference, and skips a
record whose event hashes the same as its last accepted send. A rerun then sends only what
Solvimon is missing, plus at most the one request that was in flight when the run stopped.
A changed event, or a replace back to an earlier version, is still sent. Events Solvimon
refused aren't recorded, so they are tried again.

- Before a `replace` deletes a live event, its reference is cleared from the log, so a
  replacement Solvimon refuses can't leave a record of an event it no longer holds.
- An accepted request is logged with its cost predictions before those are stored. A run
  stops at the first write that fails, so only the newest file can hold predictions it never
  stored, and the next start stores those again without sending the events.
- At the end of a run the files it read or wrote are merged into one `.snapshot.jsonl.gz`,
  without the predictions, whose first line lists the files it merged. Readers skip those, so
  files a partial delete leaves behind are ignored.

Limits:

- Run one sync per stream and log folder at a time. Overlapping runs can drop each other's
  entries when they merge the log.
- The log needs a unique reference per event. With a static `event_reference`, or records
  falling back to the stream name, every event shares one entry and the log skips nothing
  useful.
- The log keeps every reference ever sent, and each run loads and rewrites it in full: about
  1 GiB of memory and 20 seconds per million references. An entry is only needed while its
  event can still be sent again unchanged, so old entries can be pruned when the log grows
  too large.
- It only knows what this target sent: delete a stream's folder when its events are deleted
  in Solvimon some other way. The folder is per API host and platform, so switching
  environments starts from an empty log.
- Events whose timestamp falls back to `_sdc_extracted_at` or to the time of ingestion hash
  differently on every run and are never skipped.

### Configure using environment variables

This Singer target will automatically import any environment variables within the working directory's
`.env` if the `--config=ENV` is provided, such that config values will be considered if a matching
environment variable is set either in the terminal context or in the `.env` file. See
[`.env.example`](.env.example).

### Authentication and Authorization

The API key is sent as the `X-API-KEY` header and needs the `METER_DATA.INGEST`
permission, plus `METER_DATA.DELETE` when `action_field` is set. Deployments that additionally require a bearer token can set `auth_token`,
which is sent as `Authorization: Bearer <token>`, and `platform_id`, which is sent as
`x-platform-id`.

Note that `api_url` defaults to the **test** environment
(`https://test.api.solvimon.com`), so a half-configured pipeline cannot write billable
events. Set it to `https://api.solvimon.com` explicitly for production.

## Usage

You can easily run `target-solvimon` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Target Directly

```bash
target-solvimon --version
target-solvimon --help
# Test using the "Smoke Test" tap:
tap-smoke-test | target-solvimon --config /path/to/target-solvimon-config.json
```

### Sample data

[`sample_data/tickets.singer`](sample_data/tickets.singer) holds five sold tickets as
Singer messages (newline-delimited JSON), shaped like the flat columns a warehouse tap
emits: `ticket_reference`, `sold_at`, `customer_reference`, `country`, `event_name`,
`currency`, `collected_payment` and `service_fee`.

Its `customer_reference` values are placeholders: Solvimon rejects a batch whose
customer it cannot resolve, so swap in references that exist in your own environment
before running it. The same goes for `country`, which the meter defines as an enum.

[`sample_data/config.sample.json`](sample_data/config.sample.json) maps those columns
onto events of the `tickets` meter:

```json
{
  "api_key": "your_api_key_here",
  "api_url": "https://test.api.solvimon.com",
  "derive_event_id": false,
  "event_reference_field": "ticket_reference",
  "event_timestamp_field": "sold_at",
  "customer_reference_field": "customer_reference",
  "meter_reference": "tickets",
  "meter_properties": ["country", "event_name"],
  "meter_values": {
    "collected_payment": {"amount_field": "collected_payment", "currency_field": "currency"},
    "collected_payment_counter": {"number": "1"},
    "service_fee": {"amount_field": "service_fee", "currency_field": "currency"}
  },
  "extra_fields": "ignore"
}
```

Copy it, fill in your API key, and send the file to the test environment:

```bash
cp sample_data/config.sample.json config.json  # config.json is gitignored
target-solvimon --config config.json < sample_data/tickets.singer
```

Each record is sent as one event:

```json
{
  "meter_reference": "tickets",
  "customer_reference": "partner_a",
  "reference": "9d80a2b7_9bea_4599_96c1_8dea3bbb911a",
  "timestamp": "2026-09-21T13:26:00+02:00",
  "meter_properties": [
    {"reference": "country", "value": "NL"},
    {"reference": "event_name", "value": "Test event"}
  ],
  "meter_values": [
    {"reference": "collected_payment", "amount": {"currency": "EUR", "quantity": "12"}},
    {"reference": "collected_payment_counter", "number": "1"},
    {"reference": "service_fee", "amount": {"currency": "EUR", "quantity": "12"}}
  ]
}
```

That pair is the template for a real pipeline: point the settings at your own tap's
column names and the target assembles the events. Records that already carry the
Solvimon event shape need none of it — with the default `extra_fields: passthrough`
their `meter_reference`, `meter_properties` and `meter_values` are sent as they are.

## Developer Resources

Follow these instructions to contribute to this project.

### Initialize your Development Environment

Prerequisites:

- Python 3.11+
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

### Create and Run Tests

Create tests within the `tests` subfolder and
then run:

```bash
uv run pytest
```

The tests run the target against an in-process stub of the ingest API
([`tests/stub_api.py`](tests/stub_api.py)), so they need no credentials and never send
events to Solvimon. That includes the sample ticket file, which is loaded end to end in
[`tests/test_sample_data.py`](tests/test_sample_data.py).

You can also test the `target-solvimon` CLI interface directly using `uv run`:

```bash
uv run target-solvimon --help
```

### Testing with [Meltano](https://meltano.com/)

_**Note:** This target will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

Use Meltano to run an EL pipeline:

```bash
# Install meltano
uv tool install meltano

# Test invocation
meltano invoke target-solvimon --version

# Replay the sample ticket file into Solvimon
meltano run tap-singer-jsonl target-solvimon
```

[`tap-singer-jsonl`](https://hub.meltano.com/extractors/tap-singer-jsonl) replays
`sample_data/*.singer` as if a real tap had produced it, and the loader config in
`meltano.yml` maps the columns onto events of the `tickets` meter — the same mapping
as the config file above. Swap the extractor for your warehouse tap and point those
settings at its column names to load real data.

The mapping lives in `meltano.yml`, not in `.env`: environment variables outrank it,
so anything left in `.env` silently overrides what a pipeline configures. Keep `.env`
to credentials:

```bash
cp .env.example .env  # then fill in TARGET_SOLVIMON_API_KEY
```

Two things are pinned on the extractor because its 0.1.0 release is old: Python 3.11
(it does not support 3.12+) and `setuptools==80.9.0` (it imports `pkg_resources`,
dropped in setuptools 81). It also reads `local.folders` rather than `local.paths`,
which is broken in that release.

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the Meltano Singer SDK to
develop your own Singer taps and targets.
