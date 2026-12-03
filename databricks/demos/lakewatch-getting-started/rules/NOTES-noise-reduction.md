# Detection-rule noise-reduction changes (Annika's extension)

Three rules were changed to cut false positives without losing the core coverage.
These are Annika-authored changes on top of the vendored baseline, intended to be
proposed upstream to Randy after live validation. They were reviewed and then
hardened against the findings below, and each change was validated against
faithfully double-encoded synthetic data on a live Spark engine.

## service_principal_new_source_ip
- Was: alert on any source IP not seen for the principal in 30 days.
- Now: alert only when the IP's /24 subnet is new for the principal, so a new
  address inside a known /24 (NAT or DHCP rotation on the same infrastructure) is
  suppressed. Still requires an established 30-day baseline. A tunable approved-/24
  allowlist hook is in the query.
- Accepted tradeoffs: an attacker sharing the principal's /24 (e.g. a shared cloud
  NAT egress range) is not flagged; use the allowlist hook if a range is known-shared.
  IPv6 still matches on the full address (SLAAC/privacy addresses rotate within a
  /64 and can be noisy); a /64 derivation is a follow-on if IPv6 SP auth is common.
- Pre-existing (not changed): an SP with no 30-day baseline never alerts, so a
  stolen secret for a brand-new SP is not caught here. Flagged for a later decision.

## ip_access_list_weakened, ip_access_list_edited, and the scope-change follow-on
Live validation against real audit data (FEVM) corrected the earlier design. The
audit event for a list create/update/delete carries only the list id and the actor,
never the address list (confirmed: a full year of create/update events contained no
CIDR), so the content-based widening parse could never fire and was removed. The work
is now split across three signals that match what each data source can actually tell us.

- ip_access_list_weakened (High): the two unambiguous, content-free weakenings that
  the audit log does carry: deleteIpAccessList, and disabling IP access lists via the
  workspace setting. The disable check was also fixed: workspaceConfEdit batches
  settings into comma-joined key and value lists (e.g. keys
  "enableDbfsFileBrowser,enableIpAccessLists,..." with values "false,true,..."), so the
  old exact-equality check (workspaceConfKeys = 'enableIpAccessLists') never matched a
  real multi-setting edit. It now finds enableIpAccessLists by position and reads its
  matching value. Validated on real rows: delete and the positional disable both fire;
  the old check would have missed every batched disable.
- ip_access_list_edited (Low, investigative): real-time awareness that updateIpAccessList
  happened (actor, list id, time). It cannot judge scope (no addresses in the event), so
  it is low severity and points at the scope-change signal. This is the never-miss-the-edit
  signal: a transient open-then-revert still shows here even if a later snapshot nets to
  no change. Validated: real updateIpAccessList events exist and the rule executes.
- ip_access_list_scope_change (High): the periodic list snapshot plus a diff that fires
  when a list's enforced scope actually widened (a wildcard or broad /16-or-shorter CIDR
  appeared) or a list flipped to disabled. This is the content-level confirmation the audit
  log cannot give, because the widening lives in list contents that only the IP Access List
  API provides. The bundle job (which already calls that API in security_infra.py) keeps the
  current definition of each list in rpw_ip_access_list_snapshots (one row per list, overwritten
  each run, so it is bounded and the diff baseline is never pruned away), diffs the new state
  against that baseline to append any disable/widen rows to rpw_ip_access_list_changes, and prunes
  the change log past a retention window (default 180 days). Both tables are created reliably up
  front (ensure_tables), so the deferred rule always finds its table; only the API read/diff/write
  is best-effort. The pure diff/classify/hash logic is unit-tested in
  tests/test_ip_access_list_snapshot.py. Detection latency equals the capture cadence, so a
  change reverted between captures shows only as an edit (which is why the real-time edited
  rule is kept). A single narrow-host add is deliberately not treated as widening.

## credential_use_from_denied_ip
- Was: alert when a single (identity, source IP) had >= 20 denied requests in the
  window (a hardcoded threshold).
- Now: a per-identity baseline learns the source IPs that identity is chronically
  denied from (denials on >= 3 distinct days in the prior 28). Those chronic IPs are
  suppressed below an extreme-surge level, while a new source IP, a genuine surge, or
  an identity with no chronic history still alerts. Floor 20, surge 200, both tunable.
- The baseline is anchored to the current window's start (not current_date) so a
  backfill or replay run never folds the events being evaluated into their own
  baseline (mirrors the SP rule's base-CTE pattern).
- A single prior appearance does not make an IP chronic, so a probe-then-return
  attacker from one IP is not whitelisted by one early denial.
- Unit note: denied_requests and the thresholds are all per-window counts; the
  earlier design compared a per-window count against a per-day rate, which made the
  spike branch nearly dead. That was removed in favor of the floor + chronic-IP
  suppression + surge, all in the same per-window unit.
