"""Measure CDC phases using worker monotonic time and native database commit times."""

from datetime import datetime, timedelta, timezone
import json
import math
import subprocess


EVENT = "io.github.rivomesh.CdcPhase"
JFC = f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0" label="RivoMesh CDC" description="Successful CDC stage timings">
  <event name="{EVENT}">
    <setting name="enabled">true</setting>
    <setting name="threshold">0 ns</setting>
    <setting name="stackTrace">false</setting>
  </event>
</configuration>
"""


def timing_report(jfr, recording, committed, targets, epoch):
    result = subprocess.run([jfr, "print", "--json", "--events", EVENT, recording],
                            capture_output=True, text=True, check=True, timeout=45)
    events = {}
    source_commits = {}
    for event in json.loads(result.stdout)["recording"]["events"]:
        fields = event["values"]
        if fields["pipeline"] == "catalog" and fields["epoch"] == epoch and fields["sequence"] in committed:
            key = fields["sequence"], fields["subscription"], fields["phase"]
            started_nanos, elapsed_nanos = fields["startedNanos"], fields["elapsedNanos"]
            if elapsed_nanos < 0:
                raise RuntimeError("CATALOG_JFR_DURATION_INVALID")
            events.setdefault(key, []).append((started_nanos, elapsed_nanos))
            if fields["sourceCommitKnown"]:
                source_commits[fields["sequence"]] = datetime.fromtimestamp(fields["sourceCommitSecond"], timezone.utc) + (
                    timedelta(microseconds=fields["sourceCommitNano"] // 1000)
                )

    def one(sequence, subscription, phase):
        matches = events.get((sequence, subscription, phase), [])
        if len(matches) != 1:
            raise RuntimeError(f"CATALOG_JFR_SAMPLE_COUNT_{phase}_{subscription}_{sequence}_{len(matches)}")
        return matches[0]

    def summarize(seconds):
        ordered = sorted(seconds)
        percentiles = {f"p{n}": round(ordered[math.ceil(len(ordered) * n / 100) - 1] * 1000, 3)
                       for n in (50, 95, 99)}
        return {"samples": len(ordered), **percentiles, "max": round(ordered[-1] * 1000, 3)}

    journal = []
    source_to_journal = []
    by_target = {target: {phase: [] for phase in ("queueLowerBound", "queueUpperBound", "prepare", "apply", "ack")}
                 for target in targets}
    for sequence, commit_time in committed.items():
        append_start, append_duration = one(sequence, None, "journalAppend")
        journal.append(append_duration / 1_000_000_000)
        if sequence in source_commits:
            elapsed = (commit_time - source_commits[sequence]).total_seconds()
            if elapsed < 0:
                raise RuntimeError("CATALOG_JFR_SOURCE_CLOCK_ORDER_INVALID")
            source_to_journal.append(elapsed)
        for target, samples in by_target.items():
            apply_start, apply_duration = one(sequence, target, "targetApply")
            preparations = [entry for entry in events.get((sequence, target, "targetPrepare"), [])
                            if entry[0] <= apply_start]
            if not preparations:
                raise RuntimeError("CATALOG_JFR_TARGET_PREPARATION_MISSING")
            start, duration = max(preparations)
            upper = start - append_start
            if upper < 0:
                raise RuntimeError("CATALOG_JFR_MONOTONIC_ORDER_INVALID")
            # The durable commit falls within the append call. Readers can see it before the call returns.
            lower = max(0, upper - append_duration)
            _, ack_duration = one(sequence, target, "journalAck")
            for phase, nanos in (("queueLowerBound", lower), ("queueUpperBound", upper), ("prepare", duration),
                                 ("apply", apply_duration), ("ack", ack_duration)):
                samples[phase].append(nanos / 1_000_000_000)
    return {"unit": "milliseconds", "journalAppend": summarize(journal),
            "sourceCommitToJournalCommit": summarize(source_to_journal) if source_to_journal else {"samples": 0},
            "targets": {
        target: {phase: summarize(values) for phase, values in samples.items()}
        for target, samples in by_target.items()
    }}
