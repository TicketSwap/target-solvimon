"""Solvimon target sink class, which handles writing streams."""

from __future__ import annotations

import datetime as dt
import decimal
import gzip
import hashlib
import json
import re
import sys
import typing as t
import uuid
from urllib.parse import urlparse

from fsspec.core import url_to_fs
from fsspec.utils import get_protocol
from singer_sdk.exceptions import ConfigValidationError, FatalAPIError
from singer_sdk.singerlib.json import serialize_json
from singer_sdk.sinks import BatchSink

from target_solvimon.client import (
    DEFAULT_API_URL,
    DEFAULT_BACKOFF_FACTOR,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT,
    EVENTS_KEY,
    MAX_EVENTS_PER_REQUEST,
    RejectedEventsError,
    SolvimonClient,
)

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    from fsspec import AbstractFileSystem
    from singer_sdk.target_base import Target

SDC_PREFIX = "_sdc_"
EXTRACTED_AT_FIELD = "_sdc_extracted_at"
BATCHED_AT_FIELD = "_sdc_batched_at"

PREDICTIONS_FOLDER = "predictions"
PENDING_FOLDER = "pending"
PENDING_STATUS = "PENDING"

SENT_FILE_SUFFIX = ".jsonl.gz"
SNAPSHOT_FILE_SUFFIX = f".snapshot{SENT_FILE_SUFFIX}"
SENT_FILES_PER_READ = 500
FINGERPRINTS = "fingerprints"
STAGED_REPLACES = "staged_replaces"

# Fixed namespace for derived event ids: replaying a sync then produces the same ids,
# so Solvimon deduplicates instead of double-billing.
EVENT_ID_NAMESPACE = uuid.UUID("12e457de-ce18-475c-bae7-a7c692c52315")

DEFAULT_ID_FIELD = "id"
DEFAULT_REFERENCE_FIELD = "reference"
DEFAULT_TIMESTAMP_FIELD = "timestamp"
DEFAULT_CUSTOMER_REFERENCE_FIELD = "customer_reference"

# Keys of a `meter_values` entry: each entry carries exactly one of the value kinds,
# either read from a record field (`*_field`) or given as a fixed value.
AMOUNT_FIELD = "amount_field"
CURRENCY_FIELD = "currency_field"
CURRENCY = "currency"
VALUE_KINDS = ("number", "count")
METER_VALUE_KEYS = frozenset(
    {
        AMOUNT_FIELD,
        CURRENCY_FIELD,
        CURRENCY,
        *VALUE_KINDS,
        *(f"{kind}_field" for kind in VALUE_KINDS),
    }
)

ACTION_CREATE = "create"
ACTION_REPLACE = "replace"
REPLACE_REFERENCES = "replace_references"
STAGED_REFERENCES = "staged_references"

EXTRA_FIELDS_PASSTHROUGH = "passthrough"
EXTRA_FIELDS_METER_PROPERTIES = "meter_properties"
EXTRA_FIELDS_IGNORE = "ignore"
DEFAULT_EXTRA_FIELDS = EXTRA_FIELDS_PASSTHROUGH


def to_iso8601(value: t.Any) -> str:  # noqa: ANN401
    """Render a record value as an ISO 8601 timestamp string.

    Args:
        value: A datetime (the SDK parses ``date-time`` fields for us), a date, an
            epoch-seconds number, or an already formatted string.

    Returns:
        The value as an ISO 8601 string. Naive datetimes are assumed to be UTC.
    """
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.UTC)
        return value.isoformat()
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (int, float, decimal.Decimal)) and not isinstance(value, bool):
        epoch = dt.datetime.fromtimestamp(float(value), tz=dt.UTC)
        return epoch.isoformat()
    return str(value)


def to_property_value(value: t.Any) -> str:  # noqa: ANN401
    """Render a record value as a Solvimon meter property value.

    Args:
        value: Any JSON-compatible record value.

    Returns:
        The value as a string, since the API only accepts string property values.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return serialize_json(value)
    return str(value)


def build_meter_value(reference: str, spec: dict, record: dict) -> dict | None:
    """Build one meter value from its configured spec.

    Args:
        reference: Reference of the meter value in Solvimon.
        spec: The `meter_values` entry for it.
        record: Individual record in the stream.

    Returns:
        The meter value, or None when the record has no data for it — a missing
        amount is left out rather than sent as an empty one.
    """
    if AMOUNT_FIELD in spec:
        quantity = record.get(spec[AMOUNT_FIELD])
        currency = spec[CURRENCY] if CURRENCY in spec else record.get(spec[CURRENCY_FIELD])
        if quantity is None or currency is None:
            return None
        return {
            "reference": reference,
            "amount": {
                "currency": to_property_value(currency),
                "quantity": to_property_value(quantity),
            },
        }

    for kind in VALUE_KINDS:
        if kind in spec:
            return {"reference": reference, kind: to_property_value(spec[kind])}
        if f"{kind}_field" in spec:
            value = record.get(spec[f"{kind}_field"])
            if value is None:
                return None
            return {"reference": reference, kind: to_property_value(value)}

    return None  # pragma: no cover - the spec is validated on startup


def is_pending(event: dict) -> bool:
    """Return whether Solvimon has not finished the cost prediction of an event.

    Args:
        event: An event as Solvimon returns it.

    Returns:
        True when the prediction status is `PENDING`.
    """
    return (event.get("cost_prediction") or {}).get("status") == PENDING_STATUS


def safe_folder(name: str) -> str:
    """Return a name that can't leave the folder it is used in.

    Args:
        name: A stream name or host.

    Returns:
        The name with everything but letters, digits, `_` and `-` replaced by `_`.
    """
    return re.sub(r"[^\w-]", "_", name)


def fingerprint(event: dict, *, replace: bool) -> str:
    """Return a hash of everything a send of an event delivers to Solvimon.

    Args:
        event: The event as it is sent.
        replace: Whether it replaces the live event of its reference.

    Returns:
        A hex digest that changes whenever the event or its action does.
    """
    payload = serialize_json({"replace": replace, "event": event}, sort_keys=True)
    return hashlib.blake2b(payload.encode(), digest_size=16).hexdigest()


def write_sent_file(
    fs: AbstractFileSystem,
    path: str,
    sent: dict[str, str | None],
    predictions: list[dict] | None = None,
    covers: list[str] | None = None,
) -> None:
    """Write one sent log file.

    Args:
        fs: Filesystem of the sent log.
        path: The file to write.
        sent: Fingerprint by reference; None marks a reference whose live event is
            about to be deleted, so no earlier send of it counts anymore.
        predictions: Cost predictions of the request, as they are about to be stored,
            so a run that stops before storing them can store them on the next start.
        covers: For a snapshot, the names of the files it merges, written as its first
            line so readers can skip those files.
    """
    lines: list[dict[str, t.Any]] = [] if covers is None else [{"covers": covers}]
    lines += [{"reference": reference, "fingerprint": value} for reference, value in sent.items()]
    lines += [{"prediction": event} for event in predictions or []]
    body = "".join(serialize_json(line) + "\n" for line in lines)
    fs.pipe_file(path, gzip.compress(body.encode()))


def file_name(suffix: str) -> str:
    """Return a unique file name that sorts in the order files are written.

    Args:
        suffix: Extension of the file.

    Returns:
        The UTC write time followed by a random id.
    """
    return f"{dt.datetime.now(tz=dt.UTC):%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex}{suffix}"


def meter_value_spec_problems(spec: t.Any) -> list[str]:  # noqa: ANN401
    """Describe what is wrong with one `meter_values` entry.

    Args:
        spec: The configured entry.

    Returns:
        Human-readable problems, empty when the entry is usable.
    """
    if not isinstance(spec, dict):
        return [f"expected a mapping, got {type(spec).__name__}"]

    problems = []
    if unknown := sorted(set(spec) - METER_VALUE_KEYS):
        problems.append(f"unknown keys {unknown}; expected any of {sorted(METER_VALUE_KEYS)}")

    kinds = [
        key
        for key in (AMOUNT_FIELD, *VALUE_KINDS, *(f"{k}_field" for k in VALUE_KINDS))
        if key in spec
    ]
    if len(kinds) != 1:
        problems.append(
            f"expected exactly one of `{AMOUNT_FIELD}`, `number`, `number_field`, "
            f"`count` or `count_field`, got {kinds or 'none'}"
        )
    elif kinds == [AMOUNT_FIELD] and not spec.keys() & {CURRENCY, CURRENCY_FIELD}:
        problems.append(f"`{AMOUNT_FIELD}` also needs `{CURRENCY}` or `{CURRENCY_FIELD}`")

    return problems


class SolvimonSink(BatchSink):
    """Solvimon target sink class."""

    # The ingest endpoint accepts at most 1000 events per call, so make that the
    # natural batch size. Larger `batch_size_rows` values are split on send.
    MAX_SIZE_DEFAULT = MAX_EVENTS_PER_REQUEST

    def __init__(
        self,
        target: Target,
        stream_name: str,
        schema: dict,
        key_properties: t.Sequence[str] | None,
    ) -> None:
        """Initialize the sink and its API client.

        Args:
            target: Target instance.
            stream_name: Name of the stream to sink.
            schema: Schema of the stream to sink.
            key_properties: Primary key of the stream to sink.
        """
        super().__init__(target, stream_name, schema, key_properties)

        prediction_path: str | None = self.config.get("cost_prediction_path")
        self.prediction_fs: AbstractFileSystem | None = None
        if prediction_path:
            options = {"auto_mkdir": True} if get_protocol(prediction_path) == "file" else {}
            self.prediction_fs, root = url_to_fs(prediction_path, **options)
            self.predictions_dir = f"{root}/{PREDICTIONS_FOLDER}"
            self.pending_dir = f"{root}/{PENDING_FOLDER}/{safe_folder(stream_name)}"

        self.client = SolvimonClient(
            logger=self.logger,
            api_key=self.config["api_key"],
            api_url=self.config.get("api_url", DEFAULT_API_URL),
            auth_token=self.config.get("auth_token"),
            platform_id=self.config.get("platform_id"),
            timeout=self.config.get("timeout", DEFAULT_TIMEOUT),
            max_retries=self.config.get("max_retries", DEFAULT_MAX_RETRIES),
            backoff_factor=self.config.get("backoff_factor", DEFAULT_BACKOFF_FACTOR),
            cost_prediction=self.prediction_fs is not None,
        )

        self.id_field: str = self.config.get("event_id_field", DEFAULT_ID_FIELD)
        self.reference_field: str = self.config.get(
            "event_reference_field",
            DEFAULT_REFERENCE_FIELD,
        )
        self.timestamp_field: str = self.config.get(
            "event_timestamp_field",
            DEFAULT_TIMESTAMP_FIELD,
        )
        self.derive_id: bool = self.config.get("derive_event_id", True)
        self.customer_reference_field: str = self.config.get(
            "customer_reference_field",
            DEFAULT_CUSTOMER_REFERENCE_FIELD,
        )
        self.static_customer_reference: str | None = self.config.get("customer_reference")
        self.static_reference: str | None = self.config.get("event_reference")
        self.extra_fields: str = self.config.get("extra_fields", DEFAULT_EXTRA_FIELDS)
        self.action_field: str | None = self.config.get("action_field")

        self.meter_reference: str | None = self.config.get("meter_reference")
        self.property_fields: dict[str, str] = self.parse_meter_properties()
        self.value_specs: dict[str, dict] = self.parse_meter_values()
        self._consumed_fields = self.collect_consumed_fields()

        self._clobbered_fields: set[str] = set()
        self._warned_timestamp_fallback = False

        sent_log_path: str | None = self.config.get("sent_log_path")
        self.sent_fs: AbstractFileSystem | None = None
        self.sent: dict[str, str] = {}
        self._sent_log_is_compact = True
        self._sent_files: list[str] = []
        self.skipped_count = 0
        if sent_log_path:
            options = {"auto_mkdir": True} if get_protocol(sent_log_path) == "file" else {}
            self.sent_fs, root = url_to_fs(sent_log_path, **options)
            destination = urlparse(self.config.get("api_url", DEFAULT_API_URL)).netloc
            if platform_id := self.config.get("platform_id"):
                destination = f"{destination}-{platform_id}"
            self.sent_dir = f"{root}/{safe_folder(destination)}/{safe_folder(stream_name)}"
            self.load_sent_log()

    @override
    def process_record(self, record: dict, context: dict) -> None:
        """Convert a record into a Solvimon event and stage it for the batch.

        Args:
            record: Individual record in the stream.
            context: Stream partition or context dictionary.
        """
        event = self.build_event(record)
        replace = self.is_replace(record)
        self.stage_reference(event["reference"], replace=replace, context=context)
        if self.sent_fs is not None:
            event_fingerprint = fingerprint(event, replace=replace)
            if self.sent.get(event["reference"]) == event_fingerprint:
                self.skipped_count += 1
                return
            context.setdefault(FINGERPRINTS, {})[event["reference"]] = event_fingerprint
        context.setdefault("records", []).append(event)
        if replace:
            context.setdefault(REPLACE_REFERENCES, set()).add(event["reference"])

    def stage_reference(self, reference: str, *, replace: bool, context: dict) -> None:
        """Refuse a reference that a batch holds more than once alongside a replace.

        Deletes run before a whole request is ingested, so a create and a replace of
        one reference in the same batch can't be applied in order.

        Args:
            reference: Reference of the event being staged.
            replace: Whether the event replaces the live one.
            context: Stream partition or context dictionary.

        Raises:
            ValueError: If the reference repeats within the batch and one of its
                events is a replace.
        """
        staged: set[str] = context.setdefault(STAGED_REFERENCES, set())
        staged_replaces: set[str] = context.setdefault(STAGED_REPLACES, set())
        if reference in staged and (replace or reference in staged_replaces):
            msg = (
                f"Stream '{self.stream_name}' repeats reference '{reference}' within one "
                "batch alongside a replace, which can't be applied in order"
            )
            raise ValueError(msg)
        staged.add(reference)
        if replace:
            staged_replaces.add(reference)

    @override
    def process_batch(self, context: dict) -> None:
        """Send the staged events to the Solvimon ingest endpoint.

        Each chunk first deletes the live event of its `replace` records, so their
        reference is free to be ingested again with the new values.

        Args:
            context: Stream partition or context dictionary.
        """
        events: list[dict] = context.get("records", [])
        replaces: set[str] = context.get(REPLACE_REFERENCES, set())
        fingerprints: dict[str, str] = context.get(FINGERPRINTS, {})

        for start in range(0, len(events), MAX_EVENTS_PER_REQUEST):
            chunk = events[start : start + MAX_EVENTS_PER_REQUEST]
            self.unlog_sent(
                [event["reference"] for event in chunk if event["reference"] in replaces]
            )
            deleted = set()
            for reference in (event["reference"] for event in chunk):
                if reference not in replaces:
                    continue
                if self.client.delete_event(reference):
                    deleted.add(reference)
                else:
                    self.logger.debug("No live event '%s' to replace", reference)
            self.ingest(chunk, deleted, fingerprints)

    def is_replace(self, record: dict) -> bool:
        """Return whether a record replaces the event Solvimon holds for its reference.

        Args:
            record: Individual record in the stream.

        Returns:
            True for a `replace` action. Records without `action_field`, or without a
            value in it, are created.

        Raises:
            ValueError: If the action is neither `create` nor `replace`, rather than
                guess whether an event should be overwritten.
        """
        action = record.get(self.action_field) if self.action_field else None
        if action in (None, ACTION_CREATE):
            return False
        if action == ACTION_REPLACE:
            return True
        msg = (
            f"Record of stream '{self.stream_name}' has {self.action_field}={action!r}; "
            f"expected '{ACTION_CREATE}' or '{ACTION_REPLACE}'"
        )
        raise ValueError(msg)

    def ingest(
        self,
        events: list[dict],
        deleted: set[str] | frozenset[str] = frozenset(),
        fingerprints: dict[str, str] | None = None,
    ) -> None:
        """Send events, skipping only the ones Solvimon refuses.

        A refused batch is split in half and each half resent, until every refused
        event is isolated and reported with a warning. The events of every accepted
        request are recorded in the sent log, and their cost predictions stored,
        before the next request is sent, so a later failure can't lose them.

        Args:
            events: At most :data:`MAX_EVENTS_PER_REQUEST` events.
            deleted: References whose live event was deleted to replace it.
            fingerprints: Fingerprint of each event by reference, for the sent log.

        Raises:
            FatalAPIError: If Solvimon refuses a replacement whose live event was
                already deleted, since skipping it would leave the reference without a
                live event while the sync moves on.
        """
        try:
            response = self.client.ingest_events(events)
        except RejectedEventsError as error:
            if len(events) == 1 and events[0]["reference"] in deleted:
                msg = (
                    f"Solvimon rejected the replacement of event '{events[0]['reference']}' "
                    f"after its live event was deleted: {error}. "
                    f"Event: {serialize_json(events[0])}"
                )
                raise FatalAPIError(msg) from error
            if len(events) == 1:
                self.logger.warning(
                    "Skipping event of stream '%s' that Solvimon rejected: %s. Event: %s",
                    self.stream_name,
                    error,
                    serialize_json(events[0]),
                )
                return
            middle = len(events) // 2
            self.ingest(events[:middle], deleted, fingerprints)
            self.ingest(events[middle:], deleted, fingerprints)
            return

        acknowledged = response.get(EVENTS_KEY)
        if acknowledged is not None and len(acknowledged) != len(events):
            self.logger.warning(
                "Solvimon acknowledged %d of the %d events sent for stream '%s'",
                len(acknowledged),
                len(events),
                self.stream_name,
            )
        self.logger.debug(
            "Ingested %d events for stream '%s'",
            len(events),
            self.stream_name,
        )
        accepted = events
        if acknowledged is not None:
            references = {event.get("reference") for event in acknowledged}
            accepted = [event for event in events if event["reference"] in references]
        predictions = self.stamp_predictions(acknowledged or [])
        self.log_sent(accepted, fingerprints or {}, predictions)
        self.write_predictions(predictions)

    def load_sent_log(self) -> None:
        """Read the fingerprint Solvimon last accepted for each reference.

        Files a snapshot covers are skipped, so files an interrupted compaction left
        behind can't bring back what it had already cleared. Files are read in the
        order they were written, a group at a time, so the newest send of a reference
        wins. Only the newest file can hold cost predictions a stopped run never stored,
        since a run stops at the first write that fails, so only its predictions are
        stored again.
        """
        if self.sent_fs is None:
            return
        self._sent_files = sorted(self.sent_fs.glob(f"{self.sent_dir}/*{SENT_FILE_SUFFIX}"))
        if not self._sent_files:
            return
        covered = self.covered_sent_files()
        current = [path for path in self._sent_files if path.rsplit("/", 1)[-1] not in covered]
        self._sent_log_is_compact = len(self._sent_files) == 1 and self._sent_files[0].endswith(
            SNAPSHOT_FILE_SUFFIX
        )
        predictions: list[dict] = []
        for start in range(0, len(current), SENT_FILES_PER_READ):
            group = current[start : start + SENT_FILES_PER_READ]
            contents = self.sent_fs.cat(group)
            for path in group:
                for line in gzip.decompress(contents[path]).decode().splitlines():
                    entry = json.loads(line)
                    if "covers" in entry:
                        continue
                    if "prediction" in entry:
                        if path == current[-1]:
                            predictions.append(entry["prediction"])
                    elif entry["fingerprint"] is None:
                        self.sent.pop(entry["reference"], None)
                    else:
                        self.sent[entry["reference"]] = entry["fingerprint"]
        self.write_predictions(predictions)
        self.logger.info(
            "Read %d sent events of stream '%s' from %d sent log files, storing again "
            "%d cost predictions of a run that stopped",
            len(self.sent),
            self.stream_name,
            len(current),
            len(predictions),
        )

    def covered_sent_files(self) -> set[str]:
        """Return the names of the sent log files that a snapshot has merged.

        Returns:
            The names every snapshot lists on its first line.
        """
        covered: set[str] = set()
        if self.sent_fs is None:
            return covered
        for path in self._sent_files:
            if path.endswith(SNAPSHOT_FILE_SUFFIX):
                with self.sent_fs.open(path, "rb") as raw, gzip.open(raw) as snapshot:
                    covered.update(json.loads(snapshot.readline())["covers"])
        return covered

    def log_sent(
        self,
        events: list[dict],
        fingerprints: dict[str, str],
        predictions: list[dict],
    ) -> None:
        """Record the events of one accepted request, so a rerun doesn't send them again.

        The cost predictions of the request are recorded with them, so a run that stops
        before storing those predictions stores them on its next start.

        Args:
            events: Events Solvimon accepted.
            fingerprints: Fingerprint of each event by reference.
            predictions: Cost predictions of the request, stamped for storing.
        """
        if self.sent_fs is None or not events:
            return
        sent = {event["reference"]: fingerprints[event["reference"]] for event in events}
        path = f"{self.sent_dir}/{file_name(SENT_FILE_SUFFIX)}"
        write_sent_file(self.sent_fs, path, dict(sent), predictions)
        self._sent_files.append(path)
        self._sent_log_is_compact = False
        self.sent.update(sent)

    def unlog_sent(self, references: list[str]) -> None:
        """Forget the sends of references whose live event is about to be deleted.

        Written before the delete, so a replacement that never arrives can't leave a
        record that Solvimon still holds the deleted event.

        Args:
            references: References about to be replaced.
        """
        logged = [reference for reference in references if reference in self.sent]
        if self.sent_fs is None or not logged:
            return
        path = f"{self.sent_dir}/{file_name(SENT_FILE_SUFFIX)}"
        write_sent_file(self.sent_fs, path, dict.fromkeys(logged))
        self._sent_files.append(path)
        self._sent_log_is_compact = False
        for reference in logged:
            del self.sent[reference]

    def compact_sent_log(self) -> None:
        """Merge the sent log into one snapshot, then delete the files it replaces.

        The snapshot is written first and lists the files it merges: those this run
        read or wrote. Readers skip them, so files a failed or partial delete leaves
        behind are ignored, while files another run wrote meanwhile stay in the log.
        It holds no cost predictions, since the run stored them all.
        """
        if self.sent_fs is None or self._sent_log_is_compact:
            return
        path = f"{self.sent_dir}/{file_name(SNAPSHOT_FILE_SUFFIX)}"
        covers = [file.rsplit("/", 1)[-1] for file in self._sent_files]
        write_sent_file(self.sent_fs, path, dict(self.sent), covers=covers)
        self.sent_fs.rm(self._sent_files)
        self._sent_files = [path]
        self._sent_log_is_compact = True

    def stamp_predictions(self, events: list[dict]) -> list[dict]:
        """Stamp events with `_sdc_batched_at`, so the newest row per event wins on load.

        Args:
            events: Events as Solvimon returned them.

        Returns:
            The stamped events, or none when no cost predictions are stored.
        """
        if self.prediction_fs is None:
            return []
        batched_at = dt.datetime.now(tz=dt.UTC).isoformat()
        return [{**event, BATCHED_AT_FIELD: batched_at} for event in events]

    def store_predictions(self, events: list[dict]) -> None:
        """Stamp the events of one request and write them with their cost prediction.

        Args:
            events: Events as Solvimon returned them.
        """
        self.write_predictions(self.stamp_predictions(events))

    def write_predictions(self, events: list[dict]) -> None:
        """Write stamped events with their cost prediction, in one file.

        Pending ones are also listed, to be looked up again at the end of the run.
        Writing the same stamped events twice is harmless, since they load as the same
        rows.

        Args:
            events: Stamped events.
        """
        if self.prediction_fs is None or not events:
            return
        lines = "".join(serialize_json(event) + "\n" for event in events)
        self.prediction_fs.pipe_file(
            f"{self.predictions_dir}/{file_name('.jsonl.gz')}",
            gzip.compress(lines.encode()),
        )
        self.list_pending([event for event in events if is_pending(event)])

    def list_pending(self, events: list[dict]) -> None:
        """List events to look up again at the end of the run.

        Args:
            events: Events as Solvimon returned them.
        """
        if self.prediction_fs is None or not events:
            return
        self.prediction_fs.pipe_file(
            f"{self.pending_dir}/{file_name('.txt')}",
            "\n".join(event.get("id") or event["reference"] for event in events).encode(),
        )

    def recheck_pending_predictions(self) -> None:
        """Look up the events whose cost prediction was pending, and store the result.

        Only events with a final prediction are stored. Events still pending, or whose
        prediction Solvimon hasn't stored yet, are listed again for the next run. Events
        Solvimon no longer has, or has deleted since, are dropped.
        """
        if self.prediction_fs is None:
            return
        listed = self.prediction_fs.glob(f"{self.pending_dir}/*")
        if not listed:
            return
        event_ids = sorted(
            {line for path in listed for line in self.prediction_fs.cat_file(path).decode().split()}
        )
        found = (self.client.get_event(event_id) for event_id in event_ids)
        settled: list[dict] = []
        waiting: list[dict] = []
        for event in found:
            if event and not event.get("deleted"):
                waiting_for_it = not event.get("cost_prediction") or is_pending(event)
                (waiting if waiting_for_it else settled).append(event)
        self.store_predictions(settled)
        self.list_pending(waiting)
        self.prediction_fs.rm(listed)
        self.logger.info(
            "Looked up %d pending cost predictions of stream '%s': %d still pending",
            len(event_ids),
            self.stream_name,
            len(waiting),
        )

    @override
    def clean_up(self) -> None:
        """Look up pending cost predictions, compact the sent log, then close the HTTP session."""
        super().clean_up()
        self.recheck_pending_predictions()
        self.compact_sent_log()
        if self.skipped_count:
            self.logger.info(
                "Skipped %d events of stream '%s' that Solvimon already holds unchanged",
                self.skipped_count,
                self.stream_name,
            )
        self.client.close()

    def build_event(self, record: dict) -> dict:
        """Map a record onto the Solvimon event shape.

        Args:
            record: Individual record in the stream.

        Returns:
            An event object accepted by ``POST /v1/ingest/meter-datas``.
        """
        event: dict[str, t.Any] = {}
        event_id = self.event_id(record)
        if event_id is not None:
            event["id"] = event_id
        event["reference"] = self.event_reference(record)
        event["timestamp"] = self.event_timestamp(record)
        if self.meter_reference:
            event["meter_reference"] = self.meter_reference
        customer_reference = self.customer_reference(record)
        if customer_reference is not None:
            event["customer_reference"] = customer_reference

        properties = self.build_meter_properties(record)
        values = self.build_meter_values(record)
        extra = self.extra_record_fields(record)

        if self.extra_fields == EXTRA_FIELDS_METER_PROPERTIES:
            properties.extend(
                {"reference": key, "value": to_property_value(value)}
                for key, value in extra.items()
                if value is not None
            )
            extra = {}
        elif self.extra_fields == EXTRA_FIELDS_IGNORE:
            extra = {}

        if properties:
            event["meter_properties"] = properties
        if values:
            event["meter_values"] = values

        for key, value in extra.items():
            if key in event:
                # A field built from the config owns the event key, so the like-named
                # record field cannot also have it.
                self.warn_clobbered_field(key)
                continue
            event[key] = value

        return event

    def extra_record_fields(self, record: dict) -> dict:
        """Return the record fields that no setting has claimed.

        Args:
            record: Individual record in the stream.

        Returns:
            The record without its `_sdc_*` metadata and without the fields mapped
            onto the event by configuration.
        """
        return {
            key: value
            for key, value in record.items()
            if key not in self._consumed_fields and not key.startswith(SDC_PREFIX)
        }

    def build_meter_properties(self, record: dict) -> list[dict]:
        """Build the meter properties configured by `meter_properties`.

        Args:
            record: Individual record in the stream.

        Returns:
            One entry per configured property whose record field holds a value.
        """
        return [
            {"reference": reference, "value": to_property_value(record[field])}
            for reference, field in self.property_fields.items()
            if record.get(field) is not None
        ]

    def build_meter_values(self, record: dict) -> list[dict]:
        """Build the meter values configured by `meter_values`.

        Args:
            record: Individual record in the stream.

        Returns:
            One entry per configured value that the record has data for.
        """
        values = []
        for reference, spec in self.value_specs.items():
            value = build_meter_value(reference, spec, record)
            if value is not None:
                values.append(value)
        return values

    def event_id(self, record: dict) -> str | None:
        """Return the event id for a record.

        Args:
            record: Individual record in the stream.

        Returns:
            The configured id field, a derived id when the record has none, or None
            when `derive_event_id` is off and the record has none — Solvimon then
            identifies the event by its reference alone.
        """
        value = record.get(self.id_field)
        if value is not None:
            return str(value)
        return self.derived_event_id(record) if self.derive_id else None

    def event_reference(self, record: dict) -> str:
        """Return the event reference for a record.

        Args:
            record: Individual record in the stream.

        Returns:
            The static `event_reference` setting if configured, else the configured
            reference field, else the stream name.
        """
        if self.static_reference:
            return self.static_reference
        value = record.get(self.reference_field)
        return str(value) if value is not None else self.stream_name

    def customer_reference(self, record: dict) -> str | None:
        """Return the reference of the customer an event is metered against.

        Args:
            record: Individual record in the stream.

        Returns:
            The static `customer_reference` setting if configured, else the configured
            customer field, else None — Solvimon rejects events it cannot attribute to
            a customer, so this is normally set one way or the other.
        """
        if self.static_customer_reference:
            return self.static_customer_reference
        value = record.get(self.customer_reference_field)
        return str(value) if value is not None else None

    def event_timestamp(self, record: dict) -> str:
        """Return the event timestamp for a record.

        Args:
            record: Individual record in the stream.

        Returns:
            The configured timestamp field, falling back to the extraction time and
            finally to the current time.
        """
        value = record.get(self.timestamp_field)
        if value is None:
            value = record.get(EXTRACTED_AT_FIELD)
        if value is None:
            self.warn_timestamp_fallback()
            return dt.datetime.now(tz=dt.UTC).isoformat()
        return to_iso8601(value)

    def derived_event_id(self, record: dict) -> str:
        """Derive a stable event id for a record without one.

        Args:
            record: Individual record in the stream.

        Returns:
            A UUIDv5 of the stream name plus the record's key properties, or the whole
            record when the stream has no key properties.
        """
        seed = (
            {key: record.get(key) for key in self.key_properties}
            if self.key_properties
            else {key: value for key, value in record.items() if not key.startswith(SDC_PREFIX)}
        )
        name = f"{self.stream_name}:{serialize_json(seed, sort_keys=True)}"
        return str(uuid.uuid5(EVENT_ID_NAMESPACE, name))

    def parse_meter_properties(self) -> dict[str, str]:
        """Read the `meter_properties` setting.

        Returns:
            A mapping of property reference to the record field holding its value. A
            list of field names is read as properties named after those fields.

        Raises:
            ConfigValidationError: If the setting is neither a list nor a mapping.
        """
        configured = self.config.get("meter_properties") or {}
        if isinstance(configured, dict):
            return {str(key): str(value) for key, value in configured.items()}
        if isinstance(configured, list):
            return {str(field): str(field) for field in configured}

        msg = (
            "`meter_properties` must be a list of record fields or a mapping of "
            f"property reference to record field, not {type(configured).__name__}"
        )
        raise ConfigValidationError(msg)

    def parse_meter_values(self) -> dict[str, dict]:
        """Read and check the `meter_values` setting.

        Returns:
            A mapping of meter value reference to its spec.

        Raises:
            ConfigValidationError: If a spec is malformed. Checking on startup keeps a
                typo from silently dropping a billable value from every event.
        """
        configured: dict[str, dict] = self.config.get("meter_values") or {}
        errors = [
            f"`meter_values.{reference}`: {problem}"
            for reference, spec in configured.items()
            for problem in meter_value_spec_problems(spec)
        ]
        if errors:
            msg = "Invalid `meter_values` configuration"
            raise ConfigValidationError(msg, errors=errors)
        return configured

    def collect_consumed_fields(self) -> set[str]:
        """Return every record field that a setting maps onto the event.

        Returns:
            The field names that `extra_fields` should no longer see.
        """
        consumed = {
            self.id_field,
            self.reference_field,
            self.timestamp_field,
            self.customer_reference_field,
        }
        if self.action_field:
            consumed.add(self.action_field)
        consumed.update(self.property_fields.values())
        for spec in self.value_specs.values():
            consumed.update(value for key, value in spec.items() if key.endswith("_field"))
        return consumed

    def warn_timestamp_fallback(self) -> None:
        """Warn once per stream that events are stamped with the ingestion time.

        Billing periods depend on the event timestamp, so a stream falling back to
        "now" is almost always a mapping mistake rather than an intent.
        """
        if not self._warned_timestamp_fallback:
            self._warned_timestamp_fallback = True
            self.logger.warning(
                "Records of stream '%s' have no '%s' field, so their events are "
                "stamped with the time of ingestion. Set `event_timestamp_field` to "
                "the record field holding the event time.",
                self.stream_name,
                self.timestamp_field,
            )

    def warn_clobbered_field(self, key: str) -> None:
        """Warn once per stream about a record field dropped by a field remapping.

        Args:
            key: Name of the dropped record field.
        """
        if key not in self._clobbered_fields:
            self._clobbered_fields.add(key)
            self.logger.warning(
                "Dropping record field '%s' of stream '%s': it collides with the "
                "event field built from another record field",
                key,
                self.stream_name,
            )
