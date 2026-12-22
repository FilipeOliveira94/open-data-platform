"""ODP-101 evidence: the planted R1 defects against the reconciliation findings.

Run by scripts/odp_101_reconciliation_check.sh after each round, with the
stack's environment loaded. It reads the planted lists in the evaluation
bucket (the pipeline never does) and the findings through Trino, compares
them in Python, and prints counts only: no key, no row value. SQL text holds
table, column and execution names only (AGENTS.md section 8).

Checks, for every execution R1 reconciled:
- every planted duplicate_exact and duplicate_conflict key is a duplicate_key
  finding of that execution, and every duplicate_key finding was planted;
- planted null_required defects on a key column equal the lineage's
  null_key_rows of the executions in force;
- a planted file defect (version 1) leaves its date as a gap in
  mart_bioguardia_export_days, unless a version 2 of the date landed.

R3 (fines), from the finance lists' payment_cases:
- an independent SQL reference over Silver classes every notice and payment;
  the mart's per-class counts and sums and the r3_fines findings equal it;
- every planted unmatched payment is an unmatched_payment finding; every
  partial case a partial finding; every overpaid case, and every duplicate
  case with both payments landed, an overpaid finding (or partial or
  in_transit while the notice is appealed or paid with a reduction still to
  land, counted), old notices included, since a payment missing from before
  the first drop can only lower the net; a paid_then_cancelled case on a
  cancelled notice whose incident is in the window is
  paid_after_cancellation until its refund lands, then no finding;
- every r3_fines finding is explained by a planted case, a planted notice
  defect on the notice's current Silver row, the in-transit rule (its status
  day's finance drop has not landed), or, for partial and
  refund_without_payment only, a notice whose incident date precedes the
  first landed drop (an earlier payment is not in Silver).
Exit 1 when one fails.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections import Counter
from datetime import date
from pathlib import Path

import yaml

from open_data_platform.object_storage import client_from_env
from open_data_platform.simulators.bioguardia.drop import drop_prefix

ROOT = Path(__file__).resolve().parents[1]
R = "iceberg.bioguardia_reconciliation"
DUPLICATES = frozenset({"duplicate_exact", "duplicate_conflict"})


def trino(sql: str) -> list[list[str]]:
    out = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "lakehouse",
            "exec",
            "-T",
            "trino",
            "odp-trino",
            "--output-format",
            "TSV",
            "--execute",
            sql,
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line.split("\t") for line in out.splitlines() if line]


def tables() -> dict[tuple[str, str], dict]:
    project = yaml.safe_load(
        (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    return {
        (t["source"], t["table"]): t
        for t in project["vars"]["bioguardia_export_tables"]
    }


def planted(client, bucket: str, source: str, execution: str) -> dict | None:
    day, _, version = execution.rpartition("-v")
    key = f"{drop_prefix(source, date.fromisoformat(day), int(version))}/planted.json"
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except client.exceptions.NoSuchKey:
        return None
    return json.loads(body)


def found_duplicates(specs: dict[tuple[str, str], dict]) -> Counter:
    """(source, execution, table, planted-style key) of each duplicate finding."""
    found: Counter = Counter()
    for source, execution, table, business_key in trino(
        f"SELECT source_id, execution_id, table_name, business_key "
        f"FROM {R}.fct_bioguardia_export_duplicate_keys"
    ):
        spec = specs[(source, table)]
        if spec.get("record_key"):
            continue
        values = json.loads(business_key)
        found[
            (source, execution, table, "/".join(str(values[c]) for c in spec["key"]))
        ] += 1
    # Record-keyed tables: the finding names the Bronze file and row; the key
    # comes back from Bronze through a join, never through the SQL text.
    for (source, table), spec in specs.items():
        if not spec.get("record_key"):
            continue
        columns = ", ".join(f'b."{c}"' for c in spec["key"])
        for row in trino(
            f"SELECT d.execution_id, {columns} "
            f"FROM {R}.fct_bioguardia_export_duplicate_keys d "
            f"JOIN iceberg.bronze.{source}__{table} b "
            f"ON b.execution_id = d.execution_id "
            f"AND b.raw_object_key || '#' || b.record_index = d.business_key "
            f"WHERE d.source_id = '{source}' AND d.table_name = '{table}'"
        ):
            found[(source, row[0], table, "/".join(row[1:]))] += 1
    return found


# R3 reference: written apart from dbt/macros/bioguardia_fines.sql (one
# grouped join, a named time zone, NOT EXISTS for unmatched payments).
NOTICES = "iceberg.silver.bioguardia_ops__infraction_notices"
PAYMENTS = "iceberg.silver.bioguardia_finance__fine_payments"
FINANCE_MANIFEST = "iceberg.silver.bioguardia_finance__export_manifest"
SILENT = ("matched", "refunded", "no_payment")
REFERENCE = f"""
WITH pay AS (
  SELECT payment_id, notice_id, amount_brl, is_refund FROM {PAYMENTS}
),
n AS (
  SELECT notice_id, status, fine_amount_brl AS fine,
    date(status_changed_at AT TIME ZONE 'America/Sao_Paulo') AS sday
  FROM {NOTICES} WHERE notice_id IS NOT NULL
),
days AS (
  SELECT coalesce(array_agg(DISTINCT export_date), CAST(ARRAY[] AS array(date)))
    AS landed
  FROM {FINANCE_MANIFEST}
),
agg AS (
  SELECT n.notice_id, n.status, n.fine, n.sday,
    count(pay.payment_id) AS n_rows,
    count_if(pay.is_refund) AS n_refunds,
    coalesce(sum(IF(pay.is_refund, 0, pay.amount_brl)), 0) AS paid,
    coalesce(sum(IF(pay.is_refund, pay.amount_brl, 0)), 0) AS refunded
  FROM n LEFT JOIN pay ON pay.notice_id = n.notice_id
  GROUP BY n.notice_id, n.status, n.fine, n.sday
),
cls AS (
  SELECT
    a.notice_id AS business_key, 1 AS notices,
    a.n_rows - a.n_refunds AS payments, a.n_refunds AS refunds,
    IF(a.status = 'cancelled', CAST(0 AS decimal(14, 2)), a.fine) AS due,
    a.paid, a.refunded,
    CASE
      WHEN a.fine IS NULL OR a.fine < 0 THEN 'invalid_amount'
      WHEN a.status = 'cancelled' AND a.n_rows = 0 THEN 'no_payment'
      WHEN a.status = 'cancelled' AND a.paid > a.refunded THEN 'paid_after_cancellation'
      WHEN a.status = 'cancelled' AND a.paid = a.refunded THEN 'refunded'
      WHEN a.status = 'cancelled' THEN 'refund_without_payment'
      WHEN a.n_rows = 0 AND coalesce(a.status <> 'paid', true) THEN 'no_payment'
      WHEN a.paid - a.refunded > a.fine THEN 'overpaid'
      WHEN a.paid - a.refunded = a.fine THEN 'matched'
      WHEN a.status = 'paid' AND a.sday IS NOT NULL
        AND NOT contains(d.landed, a.sday) THEN 'in_transit'
      ELSE 'partial'
    END AS class
  FROM agg AS a CROSS JOIN days AS d
),
unmatched AS (
  SELECT
    p.payment_id, 0, IF(p.is_refund, 0, 1), IF(p.is_refund, 1, 0),
    CAST(0 AS decimal(14, 2)),
    IF(p.is_refund, CAST(0 AS decimal(14, 2)), p.amount_brl),
    IF(p.is_refund, p.amount_brl, CAST(0 AS decimal(14, 2))),
    'unmatched_payment'
  FROM pay AS p
  WHERE NOT EXISTS (SELECT 1 FROM n WHERE n.notice_id = p.notice_id)
),
allc AS (SELECT * FROM cls UNION ALL SELECT * FROM unmatched)
"""


R3_FINDINGS = (
    f"SELECT reason, business_key FROM {R}.fct_bioguardia_reconciliation_findings "
    "WHERE check_name = 'r3_fines'"
)


def text(expr: str) -> str:
    return f"CAST({expr} AS varchar)"


def r3_reference_matches() -> bool:
    """The mart and the r3_fines findings against the independent reference."""
    sums = [
        text(f"CAST(sum({c}) AS decimal(38, 2))") for c in ("due", "paid", "refunded")
    ]
    counts = [text(f"sum({c})") for c in ("notices", "payments", "refunds")]
    by_class = {
        row[0]: row[1:]
        for row in trino(
            REFERENCE
            + f"SELECT class, {', '.join(counts + sums)} FROM allc GROUP BY class"
        )
    }
    columns = ("notices", "payments", "refunds", "due_brl", "paid_brl", "refunded_brl")
    mart = {
        row[0]: row[1:]
        for row in trino(
            f"SELECT reconciliation_class, {', '.join(text(c) for c in columns)} "
            f"FROM {R}.mart_bioguardia_fine_reconciliation"
        )
    }
    silent = ", ".join(f"'{c}'" for c in SILENT)
    reference = {
        (c, k)
        for c, k in trino(
            REFERENCE
            + f"SELECT class, business_key FROM allc WHERE class NOT IN ({silent})"
        )
    }
    found = {(c, k) for c, k in trino(R3_FINDINGS)}
    classes_differ = sorted(
        c for c in set(by_class) | set(mart) if by_class.get(c) != mart.get(c)
    )
    print(
        "R3 reference: classes "
        + ", ".join(f"{c}={by_class[c][0]}+{by_class[c][1]}p" for c in sorted(by_class))
    )
    print(
        f"R3 reference: classes that differ from the mart: {classes_differ or 'none'}; "
        f"findings {len(found)}, reference {len(reference)}, "
        f"missing {len(reference - found)}, extra {len(found - reference)}"
    )
    return not classes_differ and reference == found


def r3_planted(documents: dict[tuple[str, str], dict]) -> bool:
    """Planted payment cases against the r3_fines findings, both ways."""
    cases: dict[str, tuple[str, str]] = {}
    notice_defects: dict[tuple[str, str], set[str]] = {}
    for (source, execution), document in documents.items():
        for case in document.get("payment_cases", []):
            cases[case["payment_id"]] = (case["notice_id"], case["case"])
        if source == "bioguardia_ops":
            for defect in document.get("record_defects", []):
                if defect["table"] == "infraction_notices":
                    notice_defects.setdefault((defect["key"], execution), set()).add(
                        defect["defect"]
                    )
    first = min(e.rpartition("-v")[0] for _, e in documents).replace("-", "")
    notices = {
        n: (status, execution, day)
        for n, status, execution, day in trino(
            "SELECT notice_id, status, execution_id, "
            + text("date(status_changed_at AT TIME ZONE 'America/Sao_Paulo')")
            + f" FROM {NOTICES} WHERE notice_id IS NOT NULL"
        )
    }
    silver_payments = {
        p: n for p, n in trino(f"SELECT payment_id, notice_id FROM {PAYMENTS}")
    }
    landed = {
        d
        for (d,) in trino(
            f"SELECT DISTINCT CAST(export_date AS varchar) FROM {FINANCE_MANIFEST}"
        )
    }
    found: dict[str, str] = {k: reason for reason, k in trino(R3_FINDINGS)}
    by_notice: dict[str, Counter] = {}
    for payment, (notice, case) in cases.items():
        if payment in silver_payments:
            by_notice.setdefault(notice, Counter())[case] += 1

    def before_window(notice: str) -> bool:
        return notice[4:12] < first

    def defect_on_current_row(notice: str) -> set[str]:
        status, execution, _ = notices[notice]
        return notice_defects.get((notice, execution), set())

    # Planted -> findings. A missing earlier payment can only lower a
    # notice's net, so partial and overpaid cases are checked on every notice
    # in Silver, old ones included; paid_then_cancelled needs the whole
    # history (its payment may precede the first drop).
    tally: Counter = Counter()
    missed: Counter = Counter()
    for payment, (notice, case) in cases.items():
        if payment not in silver_payments:
            continue
        if case == "unmatched":
            if silver_payments[payment] in notices:
                tally["unmatched: reference collides with a notice"] += 1
            elif found.get(payment) == "unmatched_payment":
                tally["unmatched: found"] += 1
            else:
                missed["unmatched"] += 1
            continue
        if notice not in notices or defect_on_current_row(notice):
            continue
        status, _, _ = notices[notice]
        reason = found.get(notice)
        cases_here = by_notice[notice]
        if case == "partial":
            if reason == "partial":
                tally["partial: found"] += 1
            else:
                missed["partial"] += 1
        elif case == "overpaid" or (
            case == "duplicate" and cases_here["duplicate"] == 2
        ):
            if reason == "overpaid":
                tally[f"{case}: found"] += 1
            elif reason in ("partial", "in_transit") and status in ("appealed", "paid"):
                tally[f"{case}: reduction still to land"] += 1
            else:
                missed[case] += 1
        elif (
            case == "paid_then_cancelled"
            and status == "cancelled"
            and not before_window(notice)
        ):
            want = None if cases_here["refund"] else "paid_after_cancellation"
            if reason == want:
                tally[f"paid_then_cancelled: {want or 'refunded, no finding'}"] += 1
            else:
                missed[case] += 1

    # Findings -> planted: every finding explained.
    explained: Counter = Counter()
    unexplained: Counter = Counter()
    for key, reason in found.items():
        if reason == "unmatched_payment":
            notice, case = cases.get(key, (None, None))
            if case == "unmatched":
                explained["unmatched_payment: planted"] += 1
            elif notice is not None and notice not in notices:
                explained["unmatched_payment: its notice is not in Silver"] += 1
            else:
                unexplained[reason] += 1
            continue
        if key not in notices:  # a notice finding names a notice Silver lacks
            unexplained[reason] += 1
            continue
        status, _, day = notices[key]
        here = by_notice.get(key, Counter())
        if defect_on_current_row(key):
            explained[f"{reason}: planted notice defect"] += 1
        elif reason == "in_transit" and status == "paid" and day not in landed:
            explained["in_transit: status day not landed"] += 1
        elif reason == "partial" and (here["partial"] or here["installment"]):
            explained["partial: partial or open installments"] += 1
        elif (
            reason in ("partial", "in_transit")
            and status in ("appealed", "paid")
            and (
                here["full"]
                or here["overpaid"]
                or here["duplicate"]
                or here["installment"]
            )
        ):
            explained[f"{reason}: reduction still to land"] += 1
        elif reason == "partial" and here["paid_then_cancelled"] and here["refund"]:
            explained["partial: refunded before the cancellation landed"] += 1
        elif reason == "overpaid" and (here["overpaid"] or here["duplicate"]):
            explained["overpaid: planted"] += 1
        elif reason == "overpaid" and any(
            silver_payments[p] == key and c == "unmatched"
            for p, (_, c) in cases.items()
            if p in silver_payments
        ):
            explained["overpaid: an unmatched reference collides with it"] += 1
        elif reason == "paid_after_cancellation" and here["paid_then_cancelled"]:
            explained["paid_after_cancellation: planted"] += 1
        elif (
            reason == "refund_without_payment"
            and here["refund"]
            and not here["paid_then_cancelled"]
        ):
            explained["refund_without_payment: its payment is not in Silver"] += 1
        elif reason in ("partial", "refund_without_payment") and before_window(key):
            # Only a payment before the first drop is missing: it can lower
            # the net (partial, refund above payments), never raise it.
            explained[f"{reason}: payments before the first drop"] += 1
        else:
            unexplained[reason] += 1
    print(
        f"R3 planted payment cases read: {len(cases)}; "
        f"in Silver: {sum(p in silver_payments for p in cases)}"
    )
    for label, count in sorted(tally.items()):
        print(f"R3 planted {label}: {count}")
    for label, count in sorted(explained.items()):
        print(f"R3 finding {label}: {count}")
    print(f"R3 planted defects not found: {dict(missed) or 'none'}")
    print(f"R3 findings not explained: {dict(unexplained) or 'none'}")
    return not missed and not unexplained and bool(cases)


def is_missing_gap(
    source: str, day: str, landed: set[tuple[str, str]], gaps: set[tuple[str, str]]
) -> bool:
    """Whether a date with a planted file defect should show as a gap and does not.

    ``mart_bioguardia_export_days`` ends at each source's last landed date, so
    a rejected date after it is no gap yet (ODP-187: ops 2026-12-20).
    """
    last = max((d for s, d in landed if s == source), default="")
    return day <= last and (source, day) not in landed | gaps


def main() -> int:
    env = os.environ
    client = client_from_env(env)
    bucket = env.get("ODP_EVALUATION_BUCKET", "odp-evaluation")
    specs = tables()
    pairs = "SELECT DISTINCT source_id, execution_id FROM"
    executions = trino(f"{pairs} {R}.mart_bioguardia_export_control")
    in_force = {
        (s, e)
        for s, e in trino(f"{pairs} {R}.mart_bioguardia_export_lineage WHERE in_force")
    }
    wanted: Counter = Counter()
    null_keys = 0
    lists = 0
    corrections = 0
    documents: dict[tuple[str, str], dict] = {}
    for source, execution in executions:
        document = planted(client, bucket, source, execution)
        if document is None:
            print(f"no planted list for one execution of {source}")
            return 1
        documents[(source, execution)] = document
        lists += 1
        corrections += len(document.get("corrections", []))
        for defect in document.get("record_defects", []):
            spec = specs.get((source, defect["table"]))
            if spec is None:
                continue
            if defect["defect"] in DUPLICATES:
                wanted[(source, execution, defect["table"], defect["key"])] += 1
            elif (
                defect["defect"] == "null_required"
                and defect.get("column") in spec["key"]
            ):
                null_keys += (source, execution) in in_force
    found = found_duplicates(specs)
    missing = len(set(wanted) - set(found))
    extra = len(set(found) - set(wanted))
    lineage = f"{R}.mart_bioguardia_export_lineage"
    lineage_null = int(
        trino(f"SELECT coalesce(sum(null_key_rows), 0) FROM {lineage} WHERE in_force")[
            0
        ][0]
    )
    # File defects: version 1 only; a date with no landed drop is a gap.
    landed = {(s, e.rpartition("-v")[0]) for s, e in executions}
    gaps = {
        (s, d)
        for s, d in trino(
            "SELECT source_id, cast(export_date AS varchar) "
            "FROM iceberg.bioguardia_shared.mart_bioguardia_export_days "
            "WHERE NOT drop_landed"
        )
    }
    file_defects = repaired = gap_missing = 0
    days = {d for _, d in landed}
    for source in ("bioguardia_ops", "bioguardia_finance"):
        for day in sorted(days):
            document = planted(client, bucket, source, f"{day}-v1")
            for _ in (document or {}).get("file_defects", []):
                file_defects += 1
                repaired += (source, day) in landed
                gap_missing += is_missing_gap(source, day, landed, gaps)
    print(f"executions reconciled: {len(executions)}; planted lists read: {lists}")
    print(
        f"planted duplicate keys: {len(wanted)}; duplicate findings: {len(found)}; "
        f"missing: {missing}; not planted: {extra}"
    )
    print(f"planted NULL keys (in force): {null_keys}; lineage: {lineage_null}")
    print(
        f"planted file defects on landed days: {file_defects}; "
        f"repaired by version 2: {repaired}; not a gap: {gap_missing}"
    )
    print(
        "planted version-2 corrections (counted under superseded_by_version): "
        f"{corrections}"
    )
    ok = (
        missing == 0
        and extra == 0
        and null_keys == lineage_null
        and gap_missing == 0
        and lists > 0
    )
    print("planted R1 defects: " + ("all found, none extra" if ok else "MISMATCH"))
    reference_ok = r3_reference_matches()
    if env.get("ODP_101_R3_PLANTED", "1") == "0":
        print("planted R3 defects: skipped (drops of two scales share ids)")
        return 0 if ok and reference_ok else 1
    planted_ok = r3_planted(documents)
    print("R3 reference: " + ("equal" if reference_ok else "MISMATCH"))
    print(
        "planted R3 defects: "
        + ("all found, all explained" if planted_ok else "MISMATCH")
    )
    return 0 if ok and reference_ok and planted_ok else 1


if __name__ == "__main__":
    sys.exit(main())
