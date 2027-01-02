-- Gold reports and validation queries (T10). Every statement is read-only.
--
-- Run in a Databricks SQL editor or a notebook %sql cell after 05_gold has
-- COMPLETED (docs/runbook.md section 9). The queries are written for the full
-- scenario:
--   Gold tables   workspace.gold_small
--   Silver tables workspace.silver_small
--   run logs      workspace.audit
-- For the demo, replace gold_small with gold and silver_small with silver. The
-- demo has no versions, records or activities, so it has no
-- fact_document_activity, fact_document_workflow or workflow_summary (parts A5, B4).
--
-- Reporting date: 2026-12-30. Change DATE'2026-12-30' to report another stored
-- date. Nothing here uses current_date(): a report is always for a stated date.
--
-- Part A has the business reports (architecture section 6). Part B checks
-- grains, relationships and replay. Expected results: runbook 9.13.


-- ===========================================================================
-- Part A: business reports
-- ===========================================================================

-- A1. Documents by department and lifecycle status.
SELECT department_id, department_name, document_status, document_count
FROM workspace.gold_small.document_summary
WHERE reporting_date = DATE'2026-12-30'
ORDER BY department_id, document_status;

-- A2. Ownership exceptions: ACTIVE documents whose owner is inactive or missing.
-- Archived, expired, draft and pending documents are counted in
-- document_count but are never active exceptions.
SELECT department_id, department_name, owner_flag,
       document_count, active_document_count
FROM workspace.gold_small.ownership_summary
WHERE reporting_date = DATE'2026-12-30'
  AND owner_flag <> 'VALID'
ORDER BY department_id, owner_flag;

-- A2b. The documents behind A2 (the review list).
SELECT s.document_id, s.department_id, s.owner_id, s.owner_flag, d.document_name
FROM workspace.gold_small.fact_document_snapshot AS s
JOIN workspace.gold_small.dim_document AS d ON d.document_id = s.document_id
WHERE s.reporting_date = DATE'2026-12-30'
  AND s.is_active_ownership_exception
ORDER BY s.document_id;

-- A3. Expiry buckets in calendar days from the reporting date. Every bucket is
-- listed, including the empty ones.
SELECT expiry_bucket, document_count, active_document_count
FROM workspace.gold_small.expiry_summary
WHERE reporting_date = DATE'2026-12-30'
ORDER BY bucket_order;

-- A3b. ACTIVE documents that expire within 30 days.
SELECT document_id, department_id, expiry_date, days_to_expiry
FROM workspace.gold_small.fact_document_snapshot
WHERE reporting_date = DATE'2026-12-30'
  AND is_active
  AND days_to_expiry BETWEEN 0 AND 30
ORDER BY days_to_expiry, document_id;

-- A4. Reconciliation issues, from the one T9 attempt Gold used. NULL counts
-- mean the rule was not evaluated in this mode (the demo). They are not zero.
SELECT rule_code, category, rule_status, evaluated,
       finding_count, affected_documents, reconciliation_run_id
FROM workspace.gold_small.reconciliation_summary
WHERE reporting_date = DATE'2026-12-30'
ORDER BY rule_code;

-- A5. Approval workflow by department. The mean covers completed approvals
-- only. Pending, rejected, invalid and ambiguous attempts are counted but never
-- averaged. It is NULL when a department has no approval.
SELECT department_id, department_name, workflow_attempts, pending_attempts,
       approved_attempts, rejected_attempts, invalid_attempts,
       ambiguous_attempts,
       ROUND(mean_approval_seconds / 86400, 2) AS mean_approval_days
FROM workspace.gold_small.workflow_summary
WHERE reporting_date = DATE'2026-12-30'
ORDER BY department_id;

-- A5b. Pending approvals, oldest first.
SELECT w.document_id, w.workflow_id, w.department_id, w.submitted_utc,
       w.submitted_by, w.submission_count
FROM workspace.gold_small.fact_document_workflow AS w
WHERE w.workflow_status = 'PENDING'
ORDER BY w.submitted_utc, w.document_id, w.workflow_id;

-- A6. Data quality: row accounting of the Silver run Gold used.
SELECT dataset, source_system, received, accepted, duplicate, superseded,
       rejected, warning_rows, is_balanced, rejection_rate,
       quality_warning_rules
FROM workspace.gold_small.data_quality_summary
WHERE reporting_date = DATE'2026-12-30'
ORDER BY dataset;


-- ===========================================================================
-- Part B: validation (expected: no rows, unless a comment says otherwise)
-- ===========================================================================

-- B1. The latest Gold attempt of the namespace and its upstream runs.
-- Expected: one row, status COMPLETED.
SELECT run_id, status, silver_run_id, quality_run_id, reconciliation_run_id,
       batch_id, profile, variant, mode, reporting_date, event_utc
FROM workspace.audit.gold_runs
WHERE gold_namespace = 'workspace.gold_small.'
  AND item = 'ALL'
  AND status IN ('COMPLETED', 'BLOCKED', 'FAILED')
ORDER BY event_utc DESC, run_id DESC
LIMIT 1;

-- B2. Rule outcomes of that attempt. Expected: no FAIL and no NOT_EVALUATED.
-- WORKFLOW_TOTALS is SKIPPED in the demo.
WITH latest AS (
  SELECT run_id FROM workspace.audit.gold_runs
  WHERE gold_namespace = 'workspace.gold_small.' AND item = 'ALL'
    AND status IN ('COMPLETED', 'BLOCKED', 'FAILED')
  ORDER BY event_utc DESC, run_id DESC LIMIT 1
)
SELECT r.item, r.category, r.severity, r.status, r.rows, r.detail
FROM workspace.audit.gold_runs AS r JOIN latest USING (run_id)
WHERE r.category IN ('EVIDENCE', 'VALIDATION')
ORDER BY r.category, r.item;

-- B3. Changes per table across attempts. A replay of unchanged Silver shows
-- inserted = updated = deleted = 0 for every table.
SELECT run_id, item, rows, inserted, updated, deleted, event_utc
FROM workspace.audit.gold_runs
WHERE gold_namespace = 'workspace.gold_small.' AND status = 'WRITTEN'
ORDER BY event_utc, item;

-- B4. Grain: repeated keys. Expected: no rows.
SELECT 'dim_department' AS t, department_id AS k, COUNT(*) AS n
  FROM workspace.gold_small.dim_department GROUP BY department_id HAVING n > 1
UNION ALL
SELECT 'dim_employee', employee_id, COUNT(*)
  FROM workspace.gold_small.dim_employee GROUP BY employee_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'dim_document', document_id, COUNT(*)
  FROM workspace.gold_small.dim_document GROUP BY document_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'dim_date', CAST(calendar_date AS STRING), COUNT(*)
  FROM workspace.gold_small.dim_date GROUP BY calendar_date HAVING COUNT(*) > 1
UNION ALL
SELECT 'fact_document_activity', activity_id, COUNT(*)
  FROM workspace.gold_small.fact_document_activity
  GROUP BY activity_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'fact_document_workflow', CONCAT(document_id, '/', workflow_id), COUNT(*)
  FROM workspace.gold_small.fact_document_workflow
  GROUP BY document_id, workflow_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'fact_document_snapshot', CONCAT(reporting_date, '/', document_id), COUNT(*)
  FROM workspace.gold_small.fact_document_snapshot
  GROUP BY reporting_date, document_id HAVING COUNT(*) > 1;

-- B5. Stored rows per table and reporting date. Compare with the 'rows' of
-- B3 for the latest attempt, and with runbook 9.13.
SELECT 'fact_document_snapshot' AS t, reporting_date, COUNT(*) AS n
  FROM workspace.gold_small.fact_document_snapshot GROUP BY reporting_date
UNION ALL
SELECT 'document_summary', reporting_date, COUNT(*)
  FROM workspace.gold_small.document_summary GROUP BY reporting_date
UNION ALL
SELECT 'ownership_summary', reporting_date, COUNT(*)
  FROM workspace.gold_small.ownership_summary GROUP BY reporting_date
UNION ALL
SELECT 'expiry_summary', reporting_date, COUNT(*)
  FROM workspace.gold_small.expiry_summary GROUP BY reporting_date
UNION ALL
SELECT 'reconciliation_summary', reporting_date, COUNT(*)
  FROM workspace.gold_small.reconciliation_summary GROUP BY reporting_date
UNION ALL
SELECT 'data_quality_summary', reporting_date, COUNT(*)
  FROM workspace.gold_small.data_quality_summary GROUP BY reporting_date
ORDER BY t, reporting_date;

-- B6. One snapshot row per current document: dim_document and the snapshot
-- match one to one. Expected: no rows.
SELECT COALESCE(d.document_id, s.document_id) AS document_id,
       d.document_id IS NULL AS missing_in_dim,
       s.document_id IS NULL AS missing_in_snapshot
FROM workspace.gold_small.dim_document AS d
FULL OUTER JOIN (
  SELECT document_id FROM workspace.gold_small.fact_document_snapshot
  WHERE reporting_date = DATE'2026-12-30'
) AS s ON s.document_id = d.document_id
WHERE d.document_id IS NULL OR s.document_id IS NULL;

-- B7. Each summary adds up to the snapshot (no join inflation). Expected:
-- one row with every difference 0.
WITH s AS (
  SELECT COUNT(*) AS docs, COUNT_IF(is_active) AS active
  FROM workspace.gold_small.fact_document_snapshot
  WHERE reporting_date = DATE'2026-12-30'
)
SELECT
  (SELECT SUM(document_count) FROM workspace.gold_small.document_summary
    WHERE reporting_date = DATE'2026-12-30') - s.docs AS document_summary_diff,
  (SELECT SUM(document_count) FROM workspace.gold_small.ownership_summary
    WHERE reporting_date = DATE'2026-12-30') - s.docs AS ownership_diff,
  (SELECT SUM(active_document_count) FROM workspace.gold_small.ownership_summary
    WHERE reporting_date = DATE'2026-12-30') - s.active AS ownership_active_diff,
  (SELECT SUM(document_count) FROM workspace.gold_small.expiry_summary
    WHERE reporting_date = DATE'2026-12-30') - s.docs AS expiry_diff,
  (SELECT SUM(active_document_count) FROM workspace.gold_small.expiry_summary
    WHERE reporting_date = DATE'2026-12-30') - s.active AS expiry_active_diff
FROM s;

-- B8. Workflow summary adds up to the workflow fact (full mode only).
-- Expected: no rows.
SELECT COALESCE(f.department_id, w.department_id) AS department_id,
       f.attempts, w.workflow_attempts
FROM (
  SELECT department_id, COUNT(*) AS attempts
  FROM workspace.gold_small.fact_document_workflow GROUP BY department_id
) AS f
FULL OUTER JOIN (
  SELECT department_id, workflow_attempts
  FROM workspace.gold_small.workflow_summary
  WHERE reporting_date = DATE'2026-12-30'
) AS w ON f.department_id <=> w.department_id
WHERE NOT (f.attempts <=> w.workflow_attempts);

-- B9. No negative or fabricated durations: elapsed_seconds exists only for
-- APPROVED and REJECTED attempts and is never negative. Expected: no rows.
SELECT document_id, workflow_id, workflow_status, elapsed_seconds
FROM workspace.gold_small.fact_document_workflow
WHERE elapsed_seconds < 0
   OR (workflow_status IN ('APPROVED', 'REJECTED')) <> (elapsed_seconds IS NOT NULL);

-- B10. Every fact date is in dim_date. Expected: no rows.
SELECT 'snapshot.reporting_date' AS col, s.reporting_date AS d
  FROM workspace.gold_small.fact_document_snapshot AS s
  LEFT ANTI JOIN workspace.gold_small.dim_date AS c
    ON c.calendar_date = s.reporting_date
UNION ALL
SELECT 'snapshot.expiry_date', s.expiry_date
  FROM workspace.gold_small.fact_document_snapshot AS s
  LEFT ANTI JOIN workspace.gold_small.dim_date AS c ON c.calendar_date = s.expiry_date
  WHERE s.expiry_date IS NOT NULL
UNION ALL
SELECT 'activity.activity_date', a.activity_date
  FROM workspace.gold_small.fact_document_activity AS a
  LEFT ANTI JOIN workspace.gold_small.dim_date AS c
    ON c.calendar_date = a.activity_date;

-- B11. The reconciliation summary equals the findings of the T9 attempt it
-- names, counted once (history across attempts is never summed).
-- Expected: no rows.
WITH used AS (
  SELECT DISTINCT reconciliation_run_id AS run_id
  FROM workspace.gold_small.reconciliation_summary
  WHERE reporting_date = DATE'2026-12-30'
),
found AS (
  SELECT r.rule_code, COUNT(*) AS findings,
         COUNT(DISTINCT r.document_id) AS documents
  FROM workspace.silver_small.reconciliation_results AS r JOIN used USING (run_id)
  GROUP BY r.rule_code
)
SELECT g.rule_code, g.finding_count, f.findings, g.affected_documents, f.documents
FROM workspace.gold_small.reconciliation_summary AS g
LEFT JOIN found AS f ON f.rule_code = g.rule_code
WHERE g.reporting_date = DATE'2026-12-30'
  AND g.finding_count IS NOT NULL
  AND (g.finding_count <> COALESCE(f.findings, 0)
       OR g.affected_documents <> COALESCE(f.documents, 0));

-- B12. Row accounting balances: received = accepted + duplicate + superseded
-- + rejected. Expected: no rows.
SELECT dataset, received, accepted, duplicate, superseded, rejected
FROM workspace.gold_small.data_quality_summary
WHERE reporting_date = DATE'2026-12-30'
  AND (NOT is_balanced
       OR received <> accepted + duplicate + superseded + rejected);

-- B13. The activity fact keeps every Silver activity exactly once.
-- Expected: one row, equal counts.
SELECT
  (SELECT COUNT(*) FROM workspace.silver_small.document_activities) AS silver_rows,
  (SELECT COUNT(*) FROM workspace.gold_small.fact_document_activity) AS gold_rows,
  (SELECT COUNT(DISTINCT activity_id)
     FROM workspace.gold_small.fact_document_activity) AS gold_keys;
