package main

import (
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lib "github.com/cncf/devstatscode"
)

const zeroSHA40 = "0000000000000000000000000000000000000000"

const insCommitRoleSQL = `
insert into gha_commits_roles(
  sha, event_id, role, actor_id, actor_login, actor_name, actor_email, dup_repo_id, dup_repo_name, dup_created_at
) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
on conflict do nothing
`

// commitInfo holds commit metadata extracted from local git history.
// git/git_commits.sh output provides: sha,b64(author_name),b64(author_email),b64(committer_name),b64(committer_email),b64(message);
type commitInfo struct {
	Sha            string
	AuthorName     string
	AuthorEmail    string
	CommitterName  string
	CommitterEmail string
	Message        string
	AuthorDate     time.Time
}

type pushEvent struct {
	EventID    int64
	ActorID    int64
	ActorLogin string
	RepoID     int64
	RepoName   string
	CreatedAt  time.Time
	Head       string
	Before     string
	Ref        string
	PushID     sql.NullInt64
	Size       sql.NullInt64
	Cnt        int64
}

type actorCacheEntry struct {
	id    int64
	login string
}

// actorCache is safe for concurrent use (guarded by mu); shared across repo goroutines.
type actorCache struct {
	mu sync.RWMutex
	m  map[[2]string]actorCacheEntry
}

var (
	// InsertCommitterRole - we don't add those roles
	InsertCommitterRole = false
	// InsertAuthorRole - we don't add those roles
	InsertAuthorRole = false

	// LegacyUnsafeBackfill controls how aggressively we backfill commits for PushEvents.
	//
	// When false (default): ONLY backfill events that are "100% deterministic" from payload:
	//   - head and before must both be present and be valid non-zero SHAs (40 or 64 hex chars).
	//   - no guessing for before==0/empty/null
	//   - no fallback to inserting head-only on git range errors
	//
	// When true: keep legacy/best-effort behavior (process before==0/empty/null, missing size, etc),
	// while still avoiding the known footgun: before==0 with size that looks like a cap/truncation marker.
	LegacyUnsafeBackfill = false

	// LegacyCappedSizes - historical "cap/truncation marker" sizes observed in GHA payloads.
	// Using these as exact commit counts for before==0 caused huge over-backfills (10k explosions).
	LegacyCappedSizes = map[int64]struct{}{
		1000:  {},
		10000: {},
	}

	// AllowNonFastForwardPushes - default=true. Ignored when LegacyUnsafeBackfill=true.
	AllowNonFastForwardPushes = true
)

func newActorCache() *actorCache {
	return &actorCache{m: make(map[[2]string]actorCacheEntry)}
}

// isZeroSHA returns true for empty strings and all-zero SHAs (of any length).
func isZeroSHA(sha string) bool {
	sha = strings.TrimSpace(sha)
	if sha == "" {
		return true
	}
	for _, c := range sha {
		if c != '0' {
			return false
		}
	}
	return true
}

func normalizeSHA(sha string) string {
	return strings.ToLower(strings.TrimSpace(sha))
}

// isValidHexSHA returns true iff sha is a full commit id: exactly 40 hex chars (SHA-1 repository) or
// exactly 64 (SHA-256 repository), case-insensitive.
func isValidHexSHA(sha string) bool {
	if len(sha) != 40 && len(sha) != lib.CommitIDLength {
		return false
	}
	for _, c := range sha {
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			continue
		}
		return false
	}
	return true
}

// isValidNonZeroSHA returns true iff sha is a full commit id (isValidHexSHA) and not all-zero.
func isValidNonZeroSHA(sha string) bool {
	sha = strings.TrimSpace(sha)
	return isValidHexSHA(sha) && !isZeroSHA(sha)
}

// gitIsAncestor checks if "ancestor" is an ancestor (or equal) of "commit" in the given repo.
// It uses "git merge-base ancestor commit" and compares the result to ancestor.
func gitIsAncestor(ctx *lib.Ctx, repoPath, ancestor, commit string) (bool, error) {
	ancestor = normalizeSHA(ancestor)
	commit = normalizeSHA(commit)
	if ancestor == "" || commit == "" {
		return false, fmt.Errorf("empty sha in ancestor check: ancestor=%q commit=%q", ancestor, commit)
	}
	out, err := lib.ExecCommand(ctx, []string{"git", "-C", repoPath, "merge-base", ancestor, commit}, nil)
	if err != nil {
		return false, err
	}
	mb := normalizeSHA(out)
	if idx := strings.IndexAny(mb, "\n\t "); idx >= 0 {
		mb = mb[:idx]
	}
	if !isValidNonZeroSHA(mb) {
		return false, fmt.Errorf("git merge-base returned unexpected output %q", out)
	}
	return mb == ancestor, nil
}

// isExitStatus128 is a best-effort detector for "unknown revision / bad object" style git failures.
func isExitStatus128(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "exit status 128")
}

// gitFetchGitHubPullRefs best-effort fetch of GitHub PR refs.
// This can recover historical commits that were only reachable via refs/pull/*.
func gitFetchGitHubPullRefs(ctx *lib.Ctx, repoPath string) error {
	_, err := lib.ExecCommand(ctx, []string{
		"git", "-C", repoPath, "fetch", "origin",
		"+refs/pull/*/head:refs/pull/*/head",
		"+refs/pull/*/merge:refs/pull/*/merge",
	}, nil)
	return err
}

func reverseStringsInPlace(a []string) {
	for i, j := 0, len(a)-1; i < j; i, j = i+1, j-1 {
		a[i], a[j] = a[j], a[i]
	}
}

// backfillPushEventCommits reconstructs gha_commits (and gha_commits_roles) for PushEvent payloads.
// dbs are processed sequentially; repos inside a DB are processed in parallel up to NCPUs.
func backfillPushEventCommits(ctx *lib.Ctx, dbs map[string]string, repoDBs map[string]map[string]struct{}) {
	if ctx.FetchCommitsMode == 0 {
		return
	}
	dtStart := time.Now()

	// Ensure git commands return output and don't abort the whole process from worker goroutines.
	prevExecOutput := ctx.ExecOutput
	prevExecFatal := ctx.ExecFatal
	prevExecQuiet := ctx.ExecQuiet
	ctx.ExecOutput = true
	ctx.ExecFatal = false
	ctx.ExecQuiet = true
	defer func() {
		ctx.ExecOutput = prevExecOutput
		ctx.ExecFatal = prevExecFatal
		ctx.ExecQuiet = prevExecQuiet
	}()

	hideCfg := lib.GetHidden(ctx, lib.HideCfgFile)
	maybeHide := lib.MaybeHideFuncTS(hideCfg)

	// DBs sequentially (deterministic order).
	dbNames := make([]string, 0, len(dbs))
	for db := range dbs {
		dbNames = append(dbNames, db)
	}
	sort.Strings(dbNames)

	allCommits := 0
	allRoles := 0
	for _, db := range dbNames {
		reposSet, ok := repoDBs[db]
		if !ok || len(reposSet) == 0 {
			continue
		}

		repos := make([]string, 0, len(reposSet))
		for r := range reposSet {
			repos = append(repos, r)
		}
		sort.Strings(repos)

		thrN := lib.GetThreadsNum(ctx)
		lib.Printf(
			"FetchCommitsMode=%d: processing DB '%s' (%d repos, threads %d, batch %d)\n",
			ctx.FetchCommitsMode, db, len(repos), thrN, ctx.GitCommitsBatch,
		)

		con := lib.PgConnDB(ctx, db)
		// Actor cache shared across repos processed for this DB (thread-safe).
		acache := newActorCache()

		// the repositories of a project include the ones without a clone (deleted or moved on
		// GitHub, excluded, never fetched) - nothing to backfill there, counted once per DB instead
		// of one error line each (same as the orphan restore)
		work := make([]string, 0, len(repos))
		nNotCloned := 0
		for _, repo := range repos {
			if _, serr := os.Stat(ctx.ReposDir + repo); os.IsNotExist(serr) {
				nNotCloned++
				if ctx.Debug > 0 {
					lib.Printf("%s/%s: repo not cloned: %s, skipping\n", db, repo, ctx.ReposDir+repo)
				}
				continue
			}
			work = append(work, repo)
		}
		if nNotCloned > 0 {
			lib.Printf("FetchCommitsMode=%d: DB '%s': skipped %d repo(s) without a clone\n", ctx.FetchCommitsMode, db, nNotCloned)
		}

		thr := make(chan struct{}, thrN)
		done := make(chan struct{}, len(work))
		var mtx sync.Mutex
		nCommits := 0
		nRoles := 0
		var dbEids []int64

		for _, repo := range work {
			thr <- struct{}{}
			repo := repo
			go func() {
				// completion is signalled only on the normal path: a fatal error (panic) in the
				// worker ends the process, and a deferred signal would let the main goroutine
				// racily print the "Finished DB" summary while the runtime is exiting
				commits, roles, eids, err := backfillRepo(ctx, con, db, repo, maybeHide, acache)
				if err != nil {
					lib.Printf("backfillRepo(DB=%s, repo=%s) error: %v\n", db, repo, err)
				}
				mtx.Lock()
				nCommits += commits
				nRoles += roles
				dbEids = append(dbEids, eids...)
				mtx.Unlock()
				<-thr
				done <- struct{}{}
			}()
		}

		for range work {
			<-done
		}
		lib.FatalOnError(con.Close())
		lib.Printf("Finished DB '%s': backfilled %d commits and %d commit roles for %d repos\n", db, nCommits, nRoles, len(work))
		if len(dbEids) > 0 {
			// texts of the pushes that took commits over from restored events and of the restored
			// events that kept some commits: gha_texts rows are keyed by event id, so only a
			// targeted rebuild reflects the moved commits
			lib.RunEventIDsPostprocessDB(ctx, db, dbEids)
		}
		allCommits += nCommits
		allRoles += nRoles
	}
	dtEnd := time.Now()
	lib.Printf("Finished all DBs: backfilled %d commits and %d commit roles in: %v\n", allCommits, allRoles, dtEnd.Sub(dtStart))
}

func backfillRepo(ctx *lib.Ctx, con *sql.DB, db, repo string, maybeHide func(string) string, acache *actorCache) (int, int, []int64, error) {
	repoPath := ctx.ReposDir + repo
	if _, err := os.Stat(repoPath); os.IsNotExist(err) {
		// Do not silently skip: user explicitly requested tracking.
		return 0, 0, nil, fmt.Errorf("%s: repo not cloned: %s", db, repoPath)
	} else if err != nil {
		return 0, 0, nil, fmt.Errorf("%s: cannot stat repo path %s: %w", db, repoPath, err)
	}

	// For mode=1 (missing only) we can limit scanning by last commit time already inserted.
	// Only rows of GHA events (event_id > 0) move the watermark: the orphan restore stamps its
	// synthetic (negative id) events with the commits' landing dates, which can be later than
	// every PushEvent loaded so far (or user-controlled and in the future) and used to starve
	// the backfill of the same sync (see the takeover below).
	dtFrom := ctx.DefaultStartDate
	if ctx.FetchCommitsMode == 1 {
		var maxDt sql.NullTime
		err := con.QueryRow(`select max(dup_created_at) from gha_commits where dup_repo_name = $1 and event_id > 0`, repo).Scan(&maxDt)
		if err != nil {
			return 0, 0, nil, fmt.Errorf("select max(dup_created_at) from gha_commits failed (db=%s, repo=%s): %w", db, repo, err)
		}
		if maxDt.Valid && maxDt.Time.After(dtFrom) {
			dtFrom = maxDt.Time
		}
	}

	events, err := selectPushEventsNeedingCommits(ctx, con, repo, dtFrom)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(events) == 0 {
		if ctx.Debug > 0 {
			lib.Printf("%s/%s: no need to backfill commits since %s\n", db, repo, dtFrom)
		}
		return 0, 0, nil, nil
	}
	lib.Printf("%s/%s: need to backfill %d events since %s\n", db, repo, len(events), dtFrom)

	pullRefsFetched := false

	// Build: event -> shas, plus global sha set.
	eventShas := make(map[int64][]string, len(events))
	shaSet := make(map[string]struct{})

	pageSize := ctx.GitCommitsBatch
	if pageSize <= 0 {
		pageSize = 1000
	}

	for _, ev := range events {
		head := normalizeSHA(ev.Head)
		before := normalizeSHA(ev.Before)

		// Always require a sane HEAD; otherwise we can't safely insert into gha_commits.sha (varchar(64)).
		if !isValidNonZeroSHA(head) {
			if ctx.Debug > 0 {
				lib.Printf("Warning: skipping PushEvent %d in %s/%s: invalid/empty/zero head SHA %q\n", ev.EventID, db, repo, ev.Head)
			}
			continue
		}

		var (
			shas []string
			gerr error
		)

		if !LegacyUnsafeBackfill {
			// STRICT mode ("100% sure"):
			// only process events where BOTH BEFORE and HEAD are valid non-zero SHAs.
			if !isValidNonZeroSHA(before) {
				if ctx.Debug > 0 {
					lib.Printf("Warning: strict mode: skipping PushEvent %d in %s/%s: invalid/empty/zero before SHA %q\n", ev.EventID, db, repo, ev.Before)
				}
				continue
			}
			shas, gerr = gitRangeCommits(ctx, repoPath, before, head, pageSize, 0)
			if gerr != nil {
				// If the repo clone doesn't have the objects, try fetching GitHub PR refs once.
				if !pullRefsFetched && isExitStatus128(gerr) {
					lib.Printf("Warning: git range failed for %s/%s event %d (%s..%s): %v, trying to fetch GitHub PR refs and retry\n",
						db, repo, ev.EventID, before, head, gerr,
					)
					if ferr := gitFetchGitHubPullRefs(ctx, repoPath); ferr != nil {
						lib.Printf("Warning: git fetch GitHub PR refs failed for %s/%s (event %d): %v\n",
							db, repo, ev.EventID, ferr,
						)
					}
					pullRefsFetched = true
					shas, gerr = gitRangeCommits(ctx, repoPath, before, head, pageSize, 0)
					if gerr != nil {
						lib.Printf(
							"Error listing commits range for %s/%s after fetching PR refs (strict mode, event %d, before %s, head %s): %v\n",
							db, repo, ev.EventID, ev.Before, ev.Head, gerr,
						)
					}
				} else {
					lib.Printf(
						"Error listing commits range for %s/%s (strict mode, event %d, before %s, head %s): %v\n",
						db, repo, ev.EventID, ev.Before, ev.Head, gerr,
					)
				}
				if gerr != nil {
					// No fallback in strict mode.
					continue
				}
			}
			// No-op push; nothing to backfill.
			if before == head {
				continue
			}
			// Optionally skip non-fast-forward / force pushes in strict mode.
			if !AllowNonFastForwardPushes {
				isFF, err := gitIsAncestor(ctx, repoPath, before, head)
				if err != nil {
					if ctx.Debug > 0 {
						lib.Printf("Warning: skipping PushEvent %d for %s (cannot determine ancestry %s..%s: %v)\n", ev.EventID, repo, before, head, err)
					}
					continue
				}
				if !isFF {
					if ctx.Debug > 0 {
						lib.Printf("Warning: skipping PushEvent %d for %s (non-fast-forward %s..%s)\n", ev.EventID, repo, before, head)
					}
					continue
				}
			}
		} else {
			// Legacy/best-effort mode (compatible with previous behavior).
			// BEFORE=0/empty is ambiguous. Historically we used payload.size to limit the scan.
			maxNeeded := 0
			if before == "" || isZeroSHA(before) || !isValidHexSHA(before) {
				// Treat missing/zero/invalid BEFORE as 000..0 sentinel for the git range script.
				before = zeroSHA40

				if ev.Size.Valid && ev.Size.Int64 > 0 {
					// Avoid the known "cap size" footgun for before==0.
					if _, capped := LegacyCappedSizes[ev.Size.Int64]; capped {
						// Treat as unknown; safest legacy fallback is head-only.
						maxNeeded = 1
					} else {
						maxNeeded = int(ev.Size.Int64)
					}
				} else {
					// No size available (post-2025 GHA); safest fallback is head-only.
					maxNeeded = 1
				}
			}

			shas, gerr = gitRangeCommits(ctx, repoPath, before, head, pageSize, maxNeeded)
			if gerr != nil {
				// Best-effort: try fetching PR refs once before falling back to head-only.
				if !pullRefsFetched && isExitStatus128(gerr) {
					if ctx.Debug > 0 {
						lib.Printf("Warning: git range failed for %s/%s event %d (%s..%s): %v, trying to fetch GitHub PR refs and retry\n",
							db, repo, ev.EventID, before, head, gerr,
						)
					}
					if ferr := gitFetchGitHubPullRefs(ctx, repoPath); ferr != nil {
						lib.Printf("Warning: git fetch GitHub PR refs failed for %s/%s (event %d): %v\n",
							db, repo, ev.EventID, ferr,
						)
					}
					pullRefsFetched = true
					shas, gerr = gitRangeCommits(ctx, repoPath, before, head, pageSize, maxNeeded)
					if gerr != nil {
						lib.Printf(
							"Error listing commits range for %s/%s after fetching PR refs (legacy mode, event %d, before %s, head %s): %v\n",
							db, repo, ev.EventID, ev.Before, ev.Head, gerr,
						)
					}
				} else {
					lib.Printf(
						"Error listing commits range for %s/%s (legacy mode, event %d, before %s, head %s): %v\n",
						db, repo, ev.EventID, ev.Before, ev.Head, gerr,
					)
				}
				// Legacy fallback: at least head commit.
				if gerr != nil || (len(shas) == 0 && isValidNonZeroSHA(head)) {
					shas = []string{head}
				}
			}
		}
		if len(shas) == 0 {
			if ctx.Debug > 0 {
				lib.Printf("Warning: no commits found for %s/%s PushEvent %d (before %s, head %s)\n", db, repo, ev.EventID, ev.Before, ev.Head)
			}
			continue
		}
		if ctx.Debug > 1 {
			lib.Printf("%s/%s PushEvent %d: found %d commits (before %s, head %s): %+v\n", db, repo, ev.EventID, len(shas), ev.Before, ev.Head, shas)
		} else if ctx.Debug == 1 {
			lib.Printf("%s/%s PushEvent %d: found %d commits (before %s, head %s)\n", db, repo, ev.EventID, len(shas), ev.Before, ev.Head)
		}
		eventShas[ev.EventID] = shas
		for _, s := range shas {
			s = normalizeSHA(s)
			if !isValidNonZeroSHA(s) {
				if ctx.Debug > 0 {
					lib.Printf("Warning: skipping invalid/empty/zero SHA for %s/%s PushEvent %d: %q\n", db, repo, ev.EventID, s)
				}
				continue
			}
			shaSet[s] = struct{}{}
		}
	}

	if len(eventShas) == 0 || len(shaSet) == 0 {
		lib.Printf("%s/%s: no commits to backfill after processing %d events\n", db, repo, len(events))
		return 0, 0, nil, nil
	}
	lib.Printf("%s/%s: need to backfill %d commits for %d events\n", db, repo, len(shaSet), len(events))

	// Fetch commit metadata for all SHAs in batches.
	shaList := make([]string, 0, len(shaSet))
	for s := range shaSet {
		shaList = append(shaList, s)
	}
	sort.Strings(shaList)

	infoMap := make(map[string]commitInfo, len(shaSet))
	for i := 0; i < len(shaList); i += pageSize {
		j := i + pageSize
		if j > len(shaList) {
			j = len(shaList)
		}
		batchInfos, ierr := gitCommitInfoBatch(ctx, repoPath, shaList[i:j])
		for sha, info := range batchInfos {
			infoMap[normalizeSHA(sha)] = info
		}
		if ierr != nil {
			lib.Printf("Warning: git_commits.sh error for %s/%s batch %d-%d/%d: %v\n", db, repo, i, j, len(shaList), ierr)
		}
	}
	if len(infoMap) == 0 {
		return 0, 0, nil, fmt.Errorf("git_commits.sh returned no commit metadata for db=%s, repo=%s (shas=%d)", db, repo, len(shaSet))
	}
	if ctx.Debug > 0 {
		lib.Printf("Fetched commit metadata for %s/%s: %d SHAs, %d records so far\n", db, repo, len(shaSet), len(infoMap))
	}

	tx, err := con.Begin()
	if err != nil {
		return 0, 0, nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// 	insCommitSQL := `
	// insert into gha_commits(
	//   sha, event_id, author_name, encrypted_email, message,
	//   is_distinct, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at,
	//   author_id, committer_id, dup_author_login, dup_committer_login,
	//   author_email, committer_name, committer_email, origin
	// )
	// select
	//   $1::varchar(40),$2,$3,$4,$5,
	//   not exists(select 1 from gha_commits c2 where c2.sha = $1::varchar(40) limit 1),
	//   $6,$7,$8,$9,$10,$11,
	//   $12,$13,$14,$15,
	//   $16,$17,$18,1
	// on conflict do nothing
	// `
	insCommitSQL := `
with inserted as (
insert into gha_commits(
  sha, event_id, author_name, message,
  is_distinct, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at,
  author_id, committer_id, dup_author_login, dup_committer_login,
  author_email, committer_name, committer_email, origin
)
select
  $1::varchar(64),$2,$3,$4,
  not exists(select 1 from gha_commits c2 where c2.sha = $1::varchar(64) limit 1),
  $5,$6,$7,$8,$9,$10,
  $11,$12,$13,$14,
  $15,$16,$17,1
on conflict do nothing
returning sha
)
delete from gha_skip_commits s using inserted i
where s.sha = i.sha and s.reason in (1,2)
`
	// Only fill missing payload size (NULL) with the computed count.
	updPayloadSQL := `update gha_payloads set size = $2 where event_id = $1 and (size is null or size <= 1) and (size is null or size <> $2)`

	insCommitStmt, err := tx.Prepare(insCommitSQL)
	if err != nil {
		return 0, 0, nil, err
	}
	defer func() { _ = insCommitStmt.Close() }()

	insRoleStmt, err := tx.Prepare(insCommitRoleSQL)
	if err != nil {
		return 0, 0, nil, err
	}
	defer func() { _ = insRoleStmt.Close() }()

	var updPayloadStmt *sql.Stmt
	if LegacyUnsafeBackfill {
		// Keep legacy behavior (and keep older workflows intact).
		updPayloadStmt, err = tx.Prepare(updPayloadSQL)
		if err != nil {
			return 0, 0, nil, err
		}
		defer func() { _ = updPayloadStmt.Close() }()
	}

	// Takeover: a commit restored earlier by the orphan restore (a synthetic PushEvent with a
	// negative id, written before this push was loaded from GHA, or before its commits could be
	// backfilled) now belongs to this GHA push. The synthetic rows of the commit go away first, so
	// the GHA row gets is_distinct and the same commit is never counted twice; a synthetic event
	// left without commits is removed with its payload, texts and files, one that kept some
	// commits (only part of its commits were pushed by this event) has its texts rebuilt.
	takeCommitSQL := `delete from gha_commits where sha = $1 and event_id < 0 returning event_id`
	takeRoleSQL := `delete from gha_commits_roles where sha = $1 and event_id < 0`
	takeCommitStmt, err := tx.Prepare(takeCommitSQL)
	if err != nil {
		return 0, 0, nil, err
	}
	defer func() { _ = takeCommitStmt.Close() }()
	takeRoleStmt, err := tx.Prepare(takeRoleSQL)
	if err != nil {
		return 0, 0, nil, err
	}
	defer func() { _ = takeRoleStmt.Close() }()
	// synthetic event id -> number of its commits taken over
	takenFrom := make(map[int64]int)
	// GHA push event ids that took commits over (texts rebuilt after the commit)
	takenBy := make(map[int64]struct{})
	nTaken := 0

	lib.Printf("%s/%s: inserting commits for %d events\n", db, repo, len(events))
	nCommits := 0
	nRoles := 0
	for _, ev := range events {
		shas := eventShas[ev.EventID]
		if ctx.Debug > 0 {
			lib.Printf("%s/%s PushEvent %d: inserting %d commits (before %s, head %s)\n", db, repo, ev.EventID, len(shas), ev.Before, ev.Head)
		}
		if len(shas) == 0 {
			if ctx.Debug > 0 {
				lib.Printf("Warning: no commits to insert for %s/%s PushEvent %d (before %s, head %s)\n", db, repo, ev.EventID, ev.Before, ev.Head)
			}
			continue
		}

		// Legacy mode: optionally update payload.size when missing/<=1.
		if updPayloadStmt != nil {
			if _, uerr := updPayloadStmt.Exec(ev.EventID, len(shas)); uerr != nil {
				return 0, 0, nil, fmt.Errorf("update gha_payloads.size (db=%s, repo=%s, event=%d): error: %w", db, repo, ev.EventID, uerr)
			}
		}

		if ev.Size.Valid && int64(len(shas)) != ev.Size.Int64 {
			lib.Printf(
				"Warning: %s/%s PushEvent %d payload size=%d, computed commits=%d (before %s, head %s)\n",
				db, repo, ev.EventID, ev.Size.Int64, len(shas), ev.Before, ev.Head,
			)
		}

		for _, sha := range shas {
			sha = normalizeSHA(sha)
			if !isValidNonZeroSHA(sha) {
				if ctx.Debug > 0 {
					lib.Printf("Warning: skipping empty/zero SHA for %s/%s PushEvent %d\n", db, repo, ev.EventID)
				}
				continue
			}

			ci, ok := infoMap[sha]
			if !ok {
				if ctx.Debug > 0 {
					lib.Printf("Warning: missing git metadata for %s/%s sha %s (event %d)\n", db, repo, sha, ev.EventID)
				}
				continue
			}

			// Take the commit over from the synthetic events of the orphan restore (if any).
			synthIDs, terr := takeOverCommit(takeCommitStmt, takeRoleStmt, sha)
			if terr != nil {
				return 0, 0, nil, fmt.Errorf("take over restored commit (db=%s, repo=%s, event=%d, sha=%s): error: %w", db, repo, ev.EventID, sha, terr)
			}
			for _, sid := range synthIDs {
				takenFrom[sid]++
				nTaken++
				if ctx.Debug > 0 {
					lib.Printf("%s/%s PushEvent %d: took over commit %s from restored event %d\n", db, repo, ev.EventID, sha, sid)
				}
			}
			if len(synthIDs) > 0 {
				takenBy[ev.EventID] = struct{}{}
			}

			// Commit table fields.
			authorNameRaw := strings.ReplaceAll(ci.AuthorName, "\x00", "")
			authorEmailRaw := strings.ReplaceAll(ci.AuthorEmail, "\x00", "")
			commNameRaw := strings.ReplaceAll(ci.CommitterName, "\x00", "")
			commEmailRaw := strings.ReplaceAll(ci.CommitterEmail, "\x00", "")

			authorName := lib.TruncToBytes(maybeHide(authorNameRaw), 120)
			authorEmail := lib.TruncToBytes(maybeHide(authorEmailRaw), 160)
			msg := lib.TruncToBytes(strings.ReplaceAll(ci.Message, "\x00", ""), 0xffff)

			// Roles fields (longer allowed).
			authorRoleName := lib.TruncToBytes(maybeHide(authorNameRaw), 160)
			authorRoleEmail := lib.TruncToBytes(maybeHide(authorEmailRaw), 160)
			commRoleName := lib.TruncToBytes(maybeHide(commNameRaw), 160)
			commRoleEmail := lib.TruncToBytes(maybeHide(commEmailRaw), 160)

			authorID, authorLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, authorNameRaw, authorEmailRaw)
			commID, commLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, commNameRaw, commEmailRaw)
			if ctx.Debug > 0 && authorID == 0 {
				lib.Printf("Warning: could not find actor for author of %s/%s sha %s (event %d): name=%q, email=%q\n", db, repo, sha, ev.EventID, authorNameRaw, authorEmailRaw)
			}
			if ctx.Debug > 0 && commID == 0 {
				lib.Printf("Warning: could not find actor for committer of %s/%s sha %s (event %d): name=%q, email=%q\n", db, repo, sha, ev.EventID, commNameRaw, commEmailRaw)
			}

			dupActorLogin := lib.TruncToBytes(maybeHide(ev.ActorLogin), 120)

			dupAuthorLogin := ""
			if authorLogin != "" {
				dupAuthorLogin = lib.TruncToBytes(maybeHide(authorLogin), 120)
			}
			dupCommLogin := ""
			if commLogin != "" {
				dupCommLogin = lib.TruncToBytes(maybeHide(commLogin), 120)
			}

			// Insert commit.
			if _, err := insCommitStmt.Exec(
				sha,
				ev.EventID,
				authorName,
				// authorEmail,
				msg,
				ev.ActorID,
				dupActorLogin,
				ev.RepoID,
				ev.RepoName,
				"PushEvent",
				ev.CreatedAt,
				authorID,
				commID,
				dupAuthorLogin,
				dupCommLogin,
				authorEmail,
				commRoleName,
				commRoleEmail,
			); err != nil {
				return 0, 0, nil, fmt.Errorf("insert gha_commits (db=%s, repo=%s, event=%d, sha=%s): error: %w", db, repo, ev.EventID, sha, err)
			}
			nCommits++

			// Insert roles: Author + Committer + trailers.
			if InsertAuthorRole {
				if err := insertRoles(insRoleStmt, sha, ev, "Author", authorID, authorLogin, authorRoleName, authorRoleEmail, maybeHide); err != nil {
					return 0, 0, nil, fmt.Errorf("insert Author role (db=%s, repo=%s, event=%d, sha=%s): error: %w", db, repo, ev.EventID, sha, err)
				}
				nRoles++
			}
			if InsertCommitterRole {
				if err := insertRoles(insRoleStmt, sha, ev, "Committer", commID, commLogin, commRoleName, commRoleEmail, maybeHide); err != nil {
					return 0, 0, nil, fmt.Errorf("insert Committer role (db=%s, repo=%s, event=%d, sha=%s): error: %w", db, repo, ev.EventID, sha, err)
				}
				nRoles++
			}

			trailerRoles := parseTrailers(ctx, ci.Message)
			for _, tr := range trailerRoles {
				name := lib.TruncToBytes(maybeHide(tr.Name), 160)
				email := lib.TruncToBytes(maybeHide(tr.Email), 160)

				tID, tLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, tr.Name, tr.Email)
				if ctx.Debug > 0 && tID == 0 {
					lib.Printf("Warning: could not find actor for trailer role of %s/%s sha %s (event %d): name=%q, email=%q\n", db, repo, sha, ev.EventID, tr.Name, tr.Email)
				}
				if err := insertRoles(insRoleStmt, sha, ev, tr.Role, tID, tLogin, name, email, maybeHide); err != nil {
					return 0, 0, nil, fmt.Errorf("insert trailer role (db=%s, repo=%s, event=%d, sha=%s, role=%s): error: %w", db, repo, ev.EventID, sha, tr.Role, err)
				}
				nRoles++
			}
		}
	}

	// Synthetic events left without commits are removed entirely, the ones that kept some commits
	// get their texts rebuilt together with the pushes that took the commits over.
	var ppEids []int64
	nRemoved := 0
	if nTaken > 0 {
		synthIDs := make([]int64, 0, len(takenFrom))
		for sid := range takenFrom {
			synthIDs = append(synthIDs, sid)
		}
		sort.Slice(synthIDs, func(i, j int) bool { return synthIDs[i] < synthIDs[j] })
		for _, sid := range synthIDs {
			var left int
			if err := tx.QueryRow(`select count(*) from gha_commits where event_id = $1`, sid).Scan(&left); err != nil {
				return 0, 0, nil, fmt.Errorf("count commits of restored event (db=%s, repo=%s, event=%d): error: %w", db, repo, sid, err)
			}
			if left > 0 {
				ppEids = append(ppEids, sid)
				continue
			}
			for _, q := range []string{
				`delete from gha_texts where event_id = $1`,
				`delete from gha_events_commits_files where event_id = $1`,
				`delete from gha_payloads where event_id = $1`,
				`delete from gha_events where id = $1`,
			} {
				if _, err := tx.Exec(q, sid); err != nil {
					return 0, 0, nil, fmt.Errorf("remove emptied restored event (db=%s, repo=%s, event=%d): error: %w", db, repo, sid, err)
				}
			}
			nRemoved++
		}
		realIDs := make([]int64, 0, len(takenBy))
		for eid := range takenBy {
			realIDs = append(realIDs, eid)
		}
		sort.Slice(realIDs, func(i, j int) bool { return realIDs[i] < realIDs[j] })
		ppEids = append(ppEids, realIDs...)
	}

	if err := tx.Commit(); err != nil {
		lib.Printf("Error committing transaction for %s/%s: %v\n", db, repo, err)
		return 0, 0, nil, err
	}
	if nTaken > 0 {
		lib.Printf(
			"%s/%s: took over %d commit(s) from %d restored push event(s) into %d GHA push event(s), removed %d emptied restored event(s)\n",
			db, repo, nTaken, len(takenFrom), len(takenBy), nRemoved,
		)
	}
	lib.Printf("%s/%s: successfully backfilled %d commits and %d commit roles for %d events\n", db, repo, nCommits, nRoles, len(events))
	return nCommits, nRoles, ppEids, nil
}

// takeOverCommit - remove the rows the orphan restore wrote for `sha` under its synthetic
// (negative id) PushEvents, returns the ids of those events (ascending). Called right before the
// commit is inserted for a GHA push, so the GHA row gets `is_distinct` when no other row is left.
func takeOverCommit(takeCommitStmt, takeRoleStmt *sql.Stmt, sha string) ([]int64, error) {
	rows, err := takeCommitStmt.Query(sha)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if _, err := takeRoleStmt.Exec(sha); err != nil {
		return nil, err
	}
	return ids, nil
}

func insertRoles(stmt *sql.Stmt, sha string, ev pushEvent, role string, actorID int64, actorLogin, actorName, actorEmail string, maybeHide func(string) string) error {
	// gha_commits_roles columns are NOT NULL (defaults: actor_id=0, actor_login/name/email='').
	if actorID < 0 {
		actorID = 0
	}
	if actorLogin != "" {
		actorLogin = lib.TruncToBytes(maybeHide(actorLogin), 120)
	} else {
		actorLogin = ""
	}
	if actorName != "" {
		actorName = lib.TruncToBytes(actorName, 160)
	} else {
		actorName = ""
	}
	if actorEmail != "" {
		actorEmail = lib.TruncToBytes(actorEmail, 160)
	} else {
		actorEmail = ""
	}
	if role != "" {
		role = lib.TruncToBytes(role, 60)
	}

	_, err := stmt.Exec(
		sha,
		ev.EventID,
		role,
		actorID,
		actorLogin,
		actorName,
		actorEmail,
		ev.RepoID,
		ev.RepoName,
		ev.CreatedAt,
	)
	return err
}

// parseGitCommitsOutput parses git/git_commits.sh output.
// Record separator: ';'
// Fields: sha,b64(author_name),b64(author_email),b64(committer_name),b64(committer_email),b64(message)
func parseGitCommitsOutput(out string, outMap map[string]commitInfo) error {
	s := strings.TrimSpace(out)
	if s == "" {
		return nil
	}

	records := strings.Split(s, ";")
	for _, rec := range records {
		rec = strings.TrimSpace(rec)
		if rec == "" {
			continue
		}
		parts := strings.Split(rec, ",")
		if len(parts) != 6 {
			return fmt.Errorf("invalid git_commits.sh record (expected 6 fields): %q", rec)
		}
		sha := strings.TrimSpace(parts[0])
		if sha == "" {
			return fmt.Errorf("empty sha in git_commits.sh record: %q", rec)
		}

		anB, err := base64.StdEncoding.DecodeString(parts[1])
		if err != nil {
			return fmt.Errorf("base64 decode author_name for %s: %w", sha, err)
		}
		aeB, err := base64.StdEncoding.DecodeString(parts[2])
		if err != nil {
			return fmt.Errorf("base64 decode author_email for %s: %w", sha, err)
		}
		cnB, err := base64.StdEncoding.DecodeString(parts[3])
		if err != nil {
			return fmt.Errorf("base64 decode committer_name for %s: %w", sha, err)
		}
		ceB, err := base64.StdEncoding.DecodeString(parts[4])
		if err != nil {
			return fmt.Errorf("base64 decode committer_email for %s: %w", sha, err)
		}
		msgB, err := base64.StdEncoding.DecodeString(parts[5])
		if err != nil {
			return fmt.Errorf("base64 decode message for %s: %w", sha, err)
		}

		// PostgreSQL text cannot contain NUL bytes; strip defensively.
		an := strings.ReplaceAll(string(anB), "\x00", "")
		ae := strings.ReplaceAll(string(aeB), "\x00", "")
		cn := strings.ReplaceAll(string(cnB), "\x00", "")
		ce := strings.ReplaceAll(string(ceB), "\x00", "")
		msg := strings.ReplaceAll(string(msgB), "\x00", "")

		outMap[sha] = commitInfo{
			Sha:            sha,
			AuthorName:     an,
			AuthorEmail:    ae,
			CommitterName:  cn,
			CommitterEmail: ce,
			Message:        msg,
		}
	}
	return nil
}

// gitCommitInfoBatch runs git/git_commits.sh for a batch. If it fails, it bisects to salvage partial results.
func gitCommitInfoBatch(ctx *lib.Ctx, repoPath string, shas []string) (map[string]commitInfo, error) {
	outMap := make(map[string]commitInfo, len(shas))
	if len(shas) == 0 {
		if ctx.Debug > 0 {
			lib.Printf("Warning: empty SHA batch for repo %s\n", repoPath)
		}
		return outMap, nil
	}

	cmdPrefix := ""
	if ctx.LocalCmd {
		cmdPrefix = lib.LocalGitScripts
	}
	args := append([]string{cmdPrefix + "git_commits.sh", repoPath}, shas...)
	out, err := lib.ExecCommand(ctx, args, nil)
	if err == nil {
		perr := parseGitCommitsOutput(out, outMap)
		if perr != nil {
			lib.Printf("Parsed git_commits.sh output for repo %s, batch size %d: %d records, parse error: %v\n", repoPath, len(shas), len(outMap), perr)
		} else {
			if ctx.Debug > 1 {
				lib.Printf("Parsed git_commits.sh output for repo %s, batch size %d: %d records: %+v\n", repoPath, len(shas), len(outMap), outMap)
			}
		}
		return outMap, perr
	}

	if ctx.Debug > 0 {
		lib.Printf("Error running git_commits.sh for repo %s, batch size %d: %v\n", repoPath, len(shas), err)
	}
	// If a batch fails, split to isolate bad SHAs but keep partial output.
	if len(shas) == 1 {
		return outMap, err
	}
	mid := len(shas) / 2
	left, errL := gitCommitInfoBatch(ctx, repoPath, shas[:mid])
	right, errR := gitCommitInfoBatch(ctx, repoPath, shas[mid:])
	for k, v := range right {
		left[k] = v
	}

	if errL != nil && errR != nil {
		return left, fmt.Errorf("git_commits.sh error for both halves: (%v) and (%v)", errL, errR)
	}
	if errL != nil {
		return left, errL
	}
	if errR != nil {
		return left, errR
	}
	return left, nil
}

// gitRangeCommits lists commits between BEFORE..HEAD using git/git_commits_range.sh paging.
//
// Script output is newest->oldest for stable paging with --skip/--max-count.
// This function reverses the final slice to return oldest->newest.
func gitRangeCommits(ctx *lib.Ctx, repoPath, before, head string, pageSize int, maxNeeded int) ([]string, error) {
	before = strings.TrimSpace(before)
	head = strings.TrimSpace(head)

	if head == "" || isZeroSHA(head) {
		return []string{}, nil
	}

	zeros := strings.Repeat("0", 40)
	if before == "" {
		before = zeros
	}

	limit := pageSize
	if limit <= 0 {
		limit = 1000
	}

	cmdPrefix := ""
	if ctx.LocalCmd {
		cmdPrefix = lib.LocalGitScripts
	}

	all := make([]string, 0, limit)
	skip := 0
	for {
		args := []string{
			cmdPrefix + "git_commits_range.sh",
			repoPath,
			before,
			head,
			fmt.Sprintf("%d", skip),
			fmt.Sprintf("%d", limit),
		}
		out, err := lib.ExecCommand(ctx, args, nil)
		if err != nil {
			return all, err
		}

		var chunk []string
		for _, line := range strings.Split(out, "\n") {
			sha := strings.TrimSpace(line)
			if sha == "" {
				continue
			}
			chunk = append(chunk, sha)
			// For BEFORE=0 case we may only need the newest maxNeeded commits.
			if maxNeeded > 0 && len(all)+len(chunk) >= maxNeeded {
				break
			}
		}
		if len(chunk) == 0 {
			break
		}

		// If maxNeeded is set and we overshot by parsing a bigger page, trim.
		if maxNeeded > 0 && len(all)+len(chunk) > maxNeeded {
			chunk = chunk[:maxNeeded-len(all)]
		}

		all = append(all, chunk...)

		if maxNeeded > 0 && len(all) >= maxNeeded {
			break
		}
		if len(chunk) < limit {
			break
		}
		skip += limit
	}

	// Reverse newest->oldest to oldest->newest.
	reverseStringsInPlace(all)
	return all, nil
}

func selectPushEventsNeedingCommits(ctx *lib.Ctx, con *sql.DB, repo string, dtFrom time.Time) ([]pushEvent, error) {
	// mode=1: missing only; mode>=2: missing + truncated (cnt < payload.size).
	// GHA events only (e.id > 0): the synthetic pushes of the orphan restore are never backfilled.
	q := `
select
  e.id,
  e.actor_id,
  e.dup_actor_login,
  e.repo_id,
  e.dup_repo_name,
  e.created_at,
  p.head,
  p.befor,
  p.ref,
  p.push_id,
  p.size,
  coalesce(c.cnt,0) as cnt
from gha_events e
join gha_payloads p on p.event_id = e.id
left join (
  select event_id, count(*) as cnt
  from gha_commits
	where dup_repo_name = $1
  and dup_created_at >= $2
  group by event_id
) c on c.event_id = e.id
where e.type = 'PushEvent'
  and e.id > 0
  and e.dup_repo_name = $1
  and e.created_at >= $2
  and (
    p.size is null
    or p.size > 0
    or (
      p.size = 0
      and p.befor is not null
      and p.befor <> ''
      and p.befor <> '0000000000000000000000000000000000000000'
    )
  )
  and (
    c.cnt is null
    or c.cnt = 0
    or (
      $3 >= 2
      and p.size is not null
      and c.cnt < p.size
    )
  )
order by e.created_at, e.id
`
	rows, err := con.Query(q, repo, dtFrom, ctx.FetchCommitsMode)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []pushEvent
	for rows.Next() {
		var ev pushEvent
		var head, bef, ref sql.NullString
		if err := rows.Scan(
			&ev.EventID,
			&ev.ActorID,
			&ev.ActorLogin,
			&ev.RepoID,
			&ev.RepoName,
			&ev.CreatedAt,
			&head,
			&bef,
			&ref,
			&ev.PushID,
			&ev.Size,
			&ev.Cnt,
		); err != nil {
			return nil, err
		}
		if head.Valid {
			ev.Head = head.String
		}
		if bef.Valid {
			ev.Before = bef.String
		}
		if ref.Valid {
			ev.Ref = ref.String
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// lookupActorNameEmailCachedTx attempts to map (name,email) to (actor_id, actor_login) using the same tables
// used by gha2db:
// - gha_actors_emails (email -> actor)
// - gha_actors_names  (name  -> actor)
// - gha_actors        (name  -> actor)
//
// Cache key uses (lower(email), lower(name)).
func lookupActorNameEmailCachedTx(ctx *lib.Ctx, tx *sql.Tx, cache *actorCache, maybeHide func(string) string, name, email string) (int64, string) {
	key := [2]string{
		strings.ToLower(strings.TrimSpace(email)),
		strings.ToLower(strings.TrimSpace(name)),
	}

	cache.mu.RLock()
	if v, ok := cache.m[key]; ok {
		cache.mu.RUnlock()
		return v.id, v.login
	}
	cache.mu.RUnlock()

	aName := strings.TrimSpace(maybeHide(name))
	aEmail := strings.TrimSpace(maybeHide(email))

	id := int64(0)
	login := ""

	if aEmail != "" {
		err := tx.QueryRow(
			`select a.id, a.login from gha_actors a, gha_actors_emails ae where a.id = ae.actor_id and lower(ae.email) = lower($1) order by a.id desc limit 1`,
			aEmail,
		).Scan(&id, &login)
		if err != nil && err != sql.ErrNoRows {
			lib.Printf("Warning: lookup actor by email failed (email=%q): error: %v\n", aEmail, err)
		}
	}

	// if id == 0 && aName != "" && len(aName) > 2 {
	if id == 0 && aName != "" {
		err := tx.QueryRow(
			`select a.id, a.login from gha_actors a, gha_actors_names an where a.id = an.actor_id and lower(an.name) = lower($1) order by a.id desc limit 1`,
			aName,
		).Scan(&id, &login)
		if err != nil && err != sql.ErrNoRows {
			lib.Printf("Warning: lookup actor by gha_actors_names failed (name=%q): error: %v\n", aName, err)
		}
	}

	// if id == 0 && aName != "" && len(aName) > 3 {
	if id == 0 && aName != "" {
		err := tx.QueryRow(
			`select id, login from gha_actors where lower(name) = lower($1) order by id desc limit 1`,
			aName,
		).Scan(&id, &login)
		if err != nil && err != sql.ErrNoRows {
			lib.Printf("Warning: lookup actor by gha_actors.name failed (name=%q): error: %v\n", aName, err)
		}
	}

	// if id == 0 && aName != "" && len(aName) > 3 {
	if id == 0 && aName != "" {
		err := tx.QueryRow(
			`select id, login from gha_actors where lower(login) = lower($1) order by id desc limit 1`,
			aName,
		).Scan(&id, &login)
		if err != nil && err != sql.ErrNoRows {
			lib.Printf("Warning: lookup actor by gha_actors.login failed (name=%q): error: %v\n", aName, err)
		}
	}

	cache.mu.Lock()
	cache.m[key] = actorCacheEntry{id: id, login: login}
	cache.mu.Unlock()

	if ctx.Debug > 0 {
		lib.Printf("lookupActorNameEmailCachedTx: name=%q, email=%q -> id=%d, login=%q\n", name, email, id, login)
	}
	return id, login
}

type trailer struct {
	Role  string
	Name  string
	Email string
}

func matchGroups(re *regexp.Regexp, s string) map[string]string {
	matches := re.FindStringSubmatch(s)
	if matches == nil {
		return nil
	}
	out := make(map[string]string)
	for i, name := range re.SubexpNames() {
		if i != 0 && name != "" {
			out[name] = matches[i]
		}
	}
	return out
}

// parseTrailers extracts commit roles from message trailers.
// The set of recognized trailers and their canonical role names is shared with gha2db
// via lib.GitTrailerPattern and lib.GitAllowedTrailers.
func parseTrailers(ctx *lib.Ctx, msg string) []trailer {
	var out []trailer
	lines := strings.Split(msg, "\n")
	for _, l := range lines {
		l = strings.TrimSpace(strings.TrimRight(l, "\r"))
		if l == "" {
			continue
		}

		m := matchGroups(lib.GitTrailerPattern, l)
		if len(m) == 0 {
			continue
		}

		key := strings.ToLower(strings.TrimSpace(m["name"]))
		value := strings.TrimSpace(m["value"])
		roles, ok := lib.GitAllowedTrailers[key]
		if !ok || len(roles) == 0 {
			continue
		}

		// Expected: Name <email>
		nameEmail := strings.Split(value, "<")
		if len(nameEmail) < 2 {
			continue
		}
		name := strings.TrimSpace(nameEmail[0])
		emailEnd := strings.Split(nameEmail[1], ">")
		if len(emailEnd) < 2 {
			continue
		}
		email := strings.TrimSpace(emailEnd[0])
		if name == "" || email == "" {
			continue
		}

		for _, role := range roles {
			if role == "" {
				continue
			}
			out = append(out, trailer{Role: role, Name: name, Email: email})
		}
	}
	if ctx.Debug > 1 {
		lib.Printf("parse trailers: '%s' -> %+v\n", msg, out)
	}
	return out
}

// restoreOrphanCommits restores commits present in git but with no gha_commits row.
// dbs are processed sequentially; repos inside a DB are processed in parallel up to NCPUs.
// excludes: database --> the repositories its project excludes (GHA2DB_EXCLUDE_REPOS, see getRepos).
// excludeOrgs: database --> the repository owners its project excludes (GHA2DB_EXCLUDE_ORGS, see getRepos).
func restoreOrphanCommits(ctx *lib.Ctx, dbs map[string]string, repoDBs map[string]map[string]struct{}, excludes, excludeOrgs map[string]map[string]bool) {
	if !ctx.RestoreOrphanCommits {
		return
	}
	dtStart := time.Now()

	prevExecOutput := ctx.ExecOutput
	prevExecFatal := ctx.ExecFatal
	prevExecQuiet := ctx.ExecQuiet
	ctx.ExecOutput = true
	ctx.ExecFatal = false
	ctx.ExecQuiet = true
	defer func() {
		ctx.ExecOutput = prevExecOutput
		ctx.ExecFatal = prevExecFatal
		ctx.ExecQuiet = prevExecQuiet
	}()

	hideCfg := lib.GetHidden(ctx, lib.HideCfgFile)
	maybeHide := lib.MaybeHideFuncTS(hideCfg)

	dbNames := make([]string, 0, len(dbs))
	for db := range dbs {
		dbNames = append(dbNames, db)
	}
	sort.Strings(dbNames)

	allReposProcessed := 0
	allCommitsChecked := 0
	allCommitsRestored := 0

	for _, db := range dbNames {
		reposSet, ok := repoDBs[db]
		if !ok || len(reposSet) == 0 {
			continue
		}

		repos := make([]string, 0, len(reposSet))
		for r := range reposSet {
			repos = append(repos, r)
		}
		sort.Strings(repos)

		thrN := lib.GetThreadsNum(ctx)
		lib.Printf("Restoring orphan commits: processing DB '%s' (%d repos, threads %d)\n", db, len(repos), thrN)

		con := lib.PgConnDB(ctx, db)
		acache := newActorCache()

		// The window, once per DB: commits that landed after the newest GHA hour loaded into this
		// database are not orphans (yet) - their PushEvents arrive with the next hour file, and
		// restoring them first would leave every such push without commits (its commits already
		// have rows under a synthetic event) until the backfill takes them over again. The upper
		// bound is the hour after the newest `gha_parsed` row (`now()` when nothing was parsed yet),
		// never later than the start of the current hour.
		var dtTo time.Time
		err := con.QueryRow(orphanHorizonSQL).Scan(&dtTo)
		if err != nil {
			lib.Printf("orphan window(DB=%s) error: %v\n", db, err)
			lib.FatalOnError(con.Close())
			continue
		}
		dtFrom := ctx.DefaultStartDate
		if ctx.OrphanCommitsRange != "" {
			dtFrom = lib.GetDateAgo(con, ctx, dtTo, ctx.OrphanCommitsRange)
		}
		lib.Printf("Restoring orphan commits: DB '%s': orphan commits since %s until %s\n", db, dtFrom, dtTo)

		aliases, err := selectRepoAliases(con)
		if err != nil {
			lib.Printf("selectRepoAliases(DB=%s) error: %v\n", db, err)
			lib.FatalOnError(con.Close())
			continue
		}
		var claimedShas sync.Map

		// Renamed repos are cloned under every historical name (gha_repos keeps them all); their
		// current name is gha_repos.alias. A historical clone is skipped when the current-name
		// clone exists (it holds the same history), otherwise its commits are attributed to the
		// current name - never to the alias (bug 61).
		work := make([]orphanRepoWork, 0, len(repos))
		nAliasesSkipped := 0
		nAliasesExcluded := 0
		nAliasesOrgExcluded := 0
		nNotCloned := 0
		for _, repo := range repos {
			name := repo
			if alias, ok := aliases[repo]; ok {
				name = alias
			}
			if name != repo {
				// the commits of a historical clone go to the current name: nothing to restore when the
				// project excludes that one (the excluded name itself is not on the list at all)
				if _, excluded := excludes[db][name]; excluded {
					nAliasesExcluded++
					if ctx.Debug > 0 {
						lib.Printf("%s/%s: historical alias of %s which is excluded (GHA2DB_EXCLUDE_REPOS), skipping\n", db, repo, name)
					}
					continue
				}
				if lib.RepoExcludedBy(nil, excludeOrgs[db], name) != "" {
					nAliasesOrgExcluded++
					if ctx.Debug > 0 {
						lib.Printf("%s/%s: historical alias of %s which is excluded (GHA2DB_EXCLUDE_ORGS), skipping\n", db, repo, name)
					}
					continue
				}
				if _, serr := os.Stat(ctx.ReposDir + name); serr == nil {
					nAliasesSkipped++
					if ctx.Debug > 0 {
						lib.Printf("%s/%s: historical alias of %s, skipping\n", db, repo, name)
					}
					continue
				}
			}
			// gha_repos holds every repository that ever had an event; the ones without a clone
			// (deleted or moved on GitHub, excluded, never fetched) have nothing to restore -
			// counted once per DB instead of one error line each (~30k log rows a day on prod)
			if _, serr := os.Stat(ctx.ReposDir + repo); os.IsNotExist(serr) {
				nNotCloned++
				if ctx.Debug > 0 {
					lib.Printf("%s/%s: repo not cloned: %s, skipping\n", db, repo, ctx.ReposDir+repo)
				}
				continue
			}
			work = append(work, orphanRepoWork{repo: repo, name: name})
		}
		if nAliasesSkipped > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d historical alias clone(s)\n", db, nAliasesSkipped)
		}
		if nAliasesExcluded > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d historical alias clone(s) of excluded repo(s) (GHA2DB_EXCLUDE_REPOS)\n", db, nAliasesExcluded)
		}
		if nAliasesOrgExcluded > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d historical alias clone(s) of repo(s) of excluded org(s) (GHA2DB_EXCLUDE_ORGS)\n", db, nAliasesOrgExcluded)
		}
		if nNotCloned > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d repo(s) without a clone\n", db, nNotCloned)
		}

		thr := make(chan struct{}, thrN)
		done := make(chan struct{}, len(work))
		var mtx sync.Mutex
		nReposProcessed := 0
		nCommitsChecked := 0
		nCommitsRestored := 0
		nEmptyClones := 0
		var nNoIdentity int64
		var dbEids []int64

		for _, w := range work {
			thr <- struct{}{}
			w := w
			go func() {
				// completion is signalled only on the normal path (see backfillPushEventCommits)
				rp, cc, cr, reids, err := restoreOrphanRepo(ctx, con, db, w.repo, w.name, dtFrom, dtTo, maybeHide, acache, &claimedShas, &nNoIdentity)
				if err != nil {
					if errors.Is(err, errEmptyClone) {
						// a clone of an empty GitHub repository: nothing to restore, counted below
						if ctx.Debug > 0 {
							lib.Printf("%s/%s: empty clone (no commits), skipping\n", db, w.repo)
						}
						mtx.Lock()
						nEmptyClones++
						mtx.Unlock()
						<-thr
						done <- struct{}{}
						return
					}
					lib.Printf("restoreOrphanRepo(DB=%s, repo=%s) error: %v\n", db, w.repo, err)
				}
				mtx.Lock()
				nReposProcessed += rp
				nCommitsChecked += cc
				nCommitsRestored += cr
				dbEids = append(dbEids, reids...)
				mtx.Unlock()
				<-thr
				done <- struct{}{}
			}()
		}

		for range work {
			<-done
		}
		lib.FatalOnError(con.Close())
		if nEmptyClones > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d empty clone(s)\n", db, nEmptyClones)
		}
		if nNoIdentity > 0 {
			lib.Printf("Restoring orphan commits: DB '%s': skipped %d commit(s) without an author/committer identity\n", db, nNoIdentity)
		}
		lib.Printf("Finished DB '%s': processed %d repos, checked %d commits, restored %d\n", db, nReposProcessed, nCommitsChecked, nCommitsRestored)
		if len(dbEids) > 0 {
			lib.RunEventIDsPostprocessDB(ctx, db, dbEids)
		}
		allReposProcessed += nReposProcessed
		allCommitsChecked += nCommitsChecked
		allCommitsRestored += nCommitsRestored
		repos = nil
		acache = nil
		debug.FreeOSMemory()
	}

	dtEnd := time.Now()
	lib.Printf("Finished orphan commit restore: processed %d repos, checked %d commits, restored %d in: %v\n",
		allReposProcessed, allCommitsChecked, allCommitsRestored, dtEnd.Sub(dtStart))
}

// orphanRepoWork - one clone to scan (repo = clone directory name) and the repo name the
// restored rows are attributed to (name = current name, differs from repo for historical aliases)
type orphanRepoWork struct {
	repo string
	name string
}

// orphanBranch - one `refs/remotes/origin/<name>` branch scanned for orphan commits
type orphanBranch struct {
	ref  string
	name string
}

// orphanPush - commits that became reachable from a branch in one first-parent step, i.e. the
// GHA PushEvent shape: head = the step commit, before = its first parent ("" for a root commit),
// ref = refs/heads/<branch>, created = the step's committer date (landing time), size = number of
// commits that landed (payload size, also counting commits that are already in the database),
// commits = the ones handled by this clone (newest first).
// In the legacy one-event-per-commit mode every commit is its own push: head = the commit,
// before = "", ref = the remote ref, created = its author date, size = 1.
type orphanPush struct {
	head    string
	before  string
	ref     string
	created time.Time
	size    int
	commits []string
}

// branchName - refs/remotes/origin/<name> or refs/heads/<name> -> <name> (anything else, e.g. HEAD,
// is returned unchanged)
func branchName(ref string) string {
	return strings.TrimPrefix(strings.TrimPrefix(ref, "refs/remotes/origin/"), "refs/heads/")
}

// pushRef - the payload ref of pushes scanned from ref: refs/heads/<name> for a remote branch, the
// ref itself otherwise (the HEAD fallback)
func pushRef(ref string) string {
	if strings.HasPrefix(ref, "refs/remotes/origin/") {
		return "refs/heads/" + branchName(ref)
	}
	return ref
}

// orphanPushActor - the identity a restored PushEvent is attributed to. GHA's pusher is best
// approximated by the committer of the step commit (grouped mode), or by its author when GitHub's
// web-flow identity committed it (UI merges); the legacy one-event-per-commit shape uses the author.
// Some tools commit with an empty identity (` <>`, e.g. ghp-import/MkDocs gh-deploy) - then the
// other identity is used; when both are empty ("", "") is returned and the caller skips the push.
func orphanPushActor(ctx *lib.Ctx, hi commitInfo) (string, string) {
	authName := strings.ReplaceAll(hi.AuthorName, "\x00", "")
	authEmail := strings.ReplaceAll(hi.AuthorEmail, "\x00", "")
	commName := strings.ReplaceAll(hi.CommitterName, "\x00", "")
	commEmail := strings.ReplaceAll(hi.CommitterEmail, "\x00", "")
	name, email := commName, commEmail
	otherName, otherEmail := authName, authEmail
	if !ctx.OrphanCommitsGroup || strings.EqualFold(strings.TrimSpace(commEmail), "noreply@github.com") {
		name, email = authName, authEmail
		otherName, otherEmail = commName, commEmail
	}
	if strings.TrimSpace(name) == "" && strings.TrimSpace(email) == "" {
		name, email = otherName, otherEmail
	}
	return name, email
}

// orphanHorizonSQL - the upper bound of the orphan restore window (timestamptz): the hour after
// the newest GHA hour parsed into the database (`now()` when there is none), capped at the start
// of the current hour. Commits landed after it are still waiting for their PushEvents.
const orphanHorizonSQL = `select least(
  coalesce(((select max(dt) from gha_parsed) at time zone 'UTC') + interval '1 hour', now()),
  date_trunc('hour', now() at time zone 'UTC') at time zone 'UTC'
)`

func restoreOrphanRepo(ctx *lib.Ctx, con *sql.DB, db, repo, name string, dtFrom, dtTo time.Time, maybeHide func(string) string, acache *actorCache, claimedShas *sync.Map, noIdentity *int64) (int, int, int, []int64, error) {
	var eids []int64
	repoPath := ctx.ReposDir + repo
	if _, err := os.Stat(repoPath); os.IsNotExist(err) {
		return 0, 0, 0, nil, fmt.Errorf("%s: repo not cloned: %s", db, repoPath)
	} else if err != nil {
		return 0, 0, 0, nil, fmt.Errorf("%s: cannot stat repo path %s: %w", db, repoPath, err)
	}

	// The default ref first; --all would also pick upstream history reachable in fork clones,
	// so only `origin/*` branches whose tip moved inside the window are added.
	defaultRef, err := gitDefaultRef(ctx, repoPath)
	if err != nil || defaultRef == "" {
		// no origin/HEAD: a clone of an EMPTY GitHub repository has no commits at all (HEAD is
		// unborn) - it used to print this warning and then a "gitListCommits failed" error on
		// every run; a repository with commits but without origin/HEAD is scanned from HEAD
		if !gitHasCommits(ctx, repoPath) {
			return 0, 0, 0, nil, errEmptyClone
		}
		defaultRef = "HEAD"
		lib.Printf("Warning: could not determine default ref for %s/%s: %v, using %s\n", db, repo, err, defaultRef)
	}
	branches := []orphanBranch{{ref: defaultRef, name: branchName(defaultRef)}}
	if ctx.OrphanCommitsAllBranches {
		more, berr := gitOriginBranches(ctx, repoPath, dtFrom)
		if berr != nil {
			lib.Printf("Warning: cannot list branches of %s/%s: %v, scanning %s only\n", db, repo, berr, defaultRef)
		}
		for _, b := range more {
			if b.ref != defaultRef {
				branches = append(branches, b)
			}
		}
		if len(branches) > 1 && ctx.Debug > 0 {
			lib.Printf("%s/%s: scanning %d branches updated since %s\n", db, repo, len(branches), dtFrom)
		}
	}

	// Every commit is handled once per clone: the default branch claims it first.
	var pushes []orphanPush
	var shas []string
	seen := make(map[string]struct{})
	for _, b := range branches {
		var bp []orphanPush
		var lerr error
		if ctx.OrphanCommitsGroup {
			bp, lerr = gitLandedCommits(ctx, repoPath, b, dtFrom, dtTo)
		} else {
			bp, lerr = gitListedCommits(ctx, repoPath, b.ref, dtFrom, dtTo)
		}
		if lerr != nil {
			if b.ref == defaultRef {
				return 0, 0, 0, nil, fmt.Errorf("gitListCommits failed for %s/%s: %w", db, repo, lerr)
			}
			lib.Printf("Warning: listing commits of %s/%s branch %s failed: %v, skipping it\n", db, repo, b.name, lerr)
			continue
		}
		nCommits, nPushes := 0, 0
		for _, p := range bp {
			kept := make([]string, 0, len(p.commits))
			for _, sha := range p.commits {
				if _, ok := seen[sha]; ok {
					continue
				}
				seen[sha] = struct{}{}
				kept = append(kept, sha)
				shas = append(shas, sha)
			}
			if len(kept) == 0 {
				continue
			}
			p.commits = kept
			pushes = append(pushes, p)
			nCommits += len(kept)
			nPushes++
		}
		if ctx.OrphanCommitsGroup && nCommits > 0 && ctx.Debug > 0 {
			lib.Printf("%s/%s: %s: %d commits in %d pushes landed since %s until %s\n", db, repo, b.name, nCommits, nPushes, dtFrom, dtTo)
		}
	}

	if len(shas) == 0 {
		if ctx.Debug > 0 {
			lib.Printf("%s/%s: no commits found since %s until %s\n", db, repo, dtFrom, dtTo)
		}
		return 0, 0, 0, nil, nil
	}

	if ctx.Debug > 0 {
		lib.Printf("%s/%s: found %d commits since %s until %s\n", db, repo, len(shas), dtFrom, dtTo)
	}

	candidates := shas

	// Existence check is DB-wide (not per dup_repo_name): renamed repos are cloned under
	// every historical name and per-name checks restored the same commits once per alias.
	batch := ctx.GitCommitsBatch
	if batch <= 0 {
		batch = 1000
	}
	existingSet := make(map[string]struct{})
	for i := 0; i < len(candidates); i += batch {
		j := i + batch
		if j > len(candidates) {
			j = len(candidates)
		}
		args := make([]interface{}, 0, j-i)
		ph := make([]string, 0, j-i)
		for k, sha := range candidates[i:j] {
			args = append(args, sha)
			ph = append(ph, "$"+strconv.Itoa(k+1))
		}
		rows, err := con.Query("select sha from gha_commits where sha in ("+strings.Join(ph, ",")+")", args...)
		if err != nil {
			return 0, 0, 0, nil, fmt.Errorf("select gha_commits shas failed (db=%s, repo=%s): %w", db, repo, err)
		}
		for rows.Next() {
			var sha string
			if err := rows.Scan(&sha); err != nil {
				_ = rows.Close()
				return 0, 0, 0, nil, err
			}
			existingSet[normalizeSHA(sha)] = struct{}{}
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return 0, 0, 0, nil, err
		}
	}

	restoreSet := make(map[string]struct{})
	toRestore := make([]string, 0, len(candidates))
	for _, sha := range candidates {
		if _, inExisting := existingSet[sha]; !inExisting {
			restoreSet[sha] = struct{}{}
			toRestore = append(toRestore, sha)
		}
	}

	if len(toRestore) == 0 {
		if ctx.Debug > 0 {
			lib.Printf("%s/%s: no orphan commits to restore\n", db, repo)
		}
		return 1, len(shas), 0, nil, nil
	}

	if ctx.Debug > 0 {
		lib.Printf("%s/%s: need to restore %d orphan commits\n", db, repo, len(toRestore))
	}

	// Metadata of the commits to restore plus the heads of their pushes (the event actor
	// is the head's committer, and a head may itself be in the database already).
	metaShas := make([]string, 0, len(toRestore))
	metaShas = append(metaShas, toRestore...)
	metaSet := make(map[string]struct{}, len(toRestore))
	for _, sha := range toRestore {
		metaSet[sha] = struct{}{}
	}
	for _, p := range pushes {
		if _, ok := metaSet[p.head]; ok {
			continue
		}
		for _, sha := range p.commits {
			if _, ok := restoreSet[sha]; ok {
				metaSet[p.head] = struct{}{}
				metaShas = append(metaShas, p.head)
				break
			}
		}
	}

	pageSize := batch

	infoMap := make(map[string]commitInfo)
	for i := 0; i < len(metaShas); i += pageSize {
		j := i + pageSize
		if j > len(metaShas) {
			j = len(metaShas)
		}
		batchInfos, ierr := gitCommitInfoBatch(ctx, repoPath, metaShas[i:j])
		for sha, info := range batchInfos {
			infoMap[normalizeSHA(sha)] = info
		}
		if ierr != nil {
			lib.Printf("Warning: git_commits.sh error for %s/%s batch %d-%d/%d: %v\n", db, repo, i, j, len(metaShas), ierr)
		}
	}

	if len(infoMap) == 0 {
		return 1, len(shas), 0, nil, fmt.Errorf("git_commits.sh returned no commit metadata for db=%s, repo=%s (shas=%d)", db, repo, len(toRestore))
	}

	if ctx.Debug > 0 {
		lib.Printf("Fetched commit metadata for %s/%s: %d SHAs, %d records\n", db, repo, len(metaShas), len(infoMap))
	}

	if name != repo && ctx.Debug > 0 {
		lib.Printf("%s/%s: attributing restored commits to %s (current name)\n", db, repo, name)
	}
	repoID, err := getRepoID(con, name)
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	if repoID == 0 && name != repo {
		repoID, err = getRepoID(con, repo)
		if err != nil {
			return 1, len(shas), 0, nil, err
		}
	}
	if repoID == 0 {
		if ctx.Debug > 0 {
			lib.Printf("%s/%s: no gha_events rows for this repo, skipping orphan commits restore\n", db, repo)
		}
		return 1, len(shas), 0, nil, nil
	}

	tx, err := con.Begin()
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	insEventSQL := `
insert into gha_events(id, type, actor_id, repo_id, created_at, dup_actor_login, dup_repo_name)
values($1,$2,$3,$4,$5,$6,$7)
on conflict do nothing
`

	insPayloadSQL := `
insert into gha_payloads(event_id, size, ref, head, befor, action, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at)
values($1,$2,$3,$4,$5,'restored_orphan_commit',$6,$7,$8,$9,$10)
on conflict do nothing
`

	insCommitSQL := `
with inserted as (
insert into gha_commits(
  sha, event_id, author_name, message,
  is_distinct, dup_actor_id, dup_actor_login, dup_repo_id, dup_repo_name, dup_type, dup_created_at,
  author_id, committer_id, dup_author_login, dup_committer_login,
  author_email, committer_name, committer_email, origin
)
values($1,$2,$3,$4,true,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,2)
on conflict do nothing
returning sha
)
delete from gha_skip_commits s using inserted i
where s.sha = i.sha and s.reason in (1,2)
`

	insEventStmt, err := tx.Prepare(insEventSQL)
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	defer func() { _ = insEventStmt.Close() }()

	insPayloadStmt, err := tx.Prepare(insPayloadSQL)
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	defer func() { _ = insPayloadStmt.Close() }()

	insCommitStmt, err := tx.Prepare(insCommitSQL)
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	defer func() { _ = insCommitStmt.Close() }()

	insRoleStmt, err := tx.Prepare(insCommitRoleSQL)
	if err != nil {
		return 1, len(shas), 0, nil, err
	}
	defer func() { _ = insRoleStmt.Close() }()

	nRestored := 0
	for _, push := range pushes {
		// Commits of this push that can be restored: not in the database, with git metadata,
		// not restored by another clone meanwhile (claim late: an un-restorable alias must not
		// block a valid one).
		todo := make([]string, 0, len(push.commits))
		for _, sha := range push.commits {
			if _, ok := restoreSet[sha]; !ok {
				continue
			}
			if _, ok := infoMap[sha]; !ok {
				if ctx.Debug > 0 {
					lib.Printf("Warning: missing git metadata for %s/%s sha %s\n", db, repo, sha)
				}
				continue
			}
			todo = append(todo, sha)
		}
		if len(todo) == 0 {
			continue
		}
		hi, ok := infoMap[push.head]
		if !ok {
			if ctx.Debug > 0 {
				lib.Printf("Warning: missing git metadata for %s/%s push head %s, skipping %d commits\n", db, repo, push.head, len(todo))
			}
			continue
		}
		// The event actor: GHA's pusher, approximated from the step commit (see orphanPushActor).
		actorNameRaw, actorEmailRaw := orphanPushActor(ctx, hi)
		actorID, actorLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, actorNameRaw, actorEmailRaw)
		dupActorLogin := actorLogin
		if dupActorLogin == "" {
			dupActorLogin = actorNameRaw
		}
		dupActorLogin = lib.TruncToBytes(maybeHide(dupActorLogin), 120)
		if strings.TrimSpace(dupActorLogin) == "" {
			// Neither the committer nor the author of the step commit has a usable identity
			// (` <>` commits of deploy tools like ghp-import/MkDocs): the push cannot be attributed
			// to anybody. A PushEvent with an empty pusher login would poison every login based
			// tag/metric (users_tags -> the `user_activity` metric fails on a "" column), so these
			// commits are left alone (bug 71). Counted once per DB, not claimed: another clone of
			// the same repository hits the same commit and skips it too.
			atomic.AddInt64(noIdentity, int64(len(todo)))
			if ctx.Debug > 0 {
				lib.Printf("%s/%s: push %s: no usable author/committer identity, skipping %d commit(s)\n", db, repo, push.head, len(todo))
			}
			continue
		}
		claimed := make([]string, 0, len(todo))
		for _, sha := range todo {
			if _, loaded := claimedShas.LoadOrStore(sha, struct{}{}); loaded {
				continue
			}
			claimed = append(claimed, sha)
		}
		if len(claimed) == 0 {
			continue
		}

		createdAt := push.created
		eventID := lib.NegativeArtificialID([]string{"PushEvent", name, push.head})
		exists, conflict, existingDt, cerr := orphanEventCheck(tx, eventID, name, push.head)
		if cerr != nil {
			lib.Printf("Warning: event id check failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, push.head, cerr)
			continue
		}
		if conflict {
			continue
		}
		if exists {
			// The same push is already there (a legacy one-event-per-commit row or an earlier
			// run) - its remaining commits join the existing event.
			createdAt = existingDt
		} else {
			if _, err := insEventStmt.Exec(
				eventID, "PushEvent", actorID, repoID, createdAt, dupActorLogin, name,
			); err != nil {
				lib.Printf("Warning: insert gha_events failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, push.head, err)
				continue
			}
			if _, err := insPayloadStmt.Exec(
				eventID, push.size, push.ref, push.head, push.before, dupActorLogin, repoID, name, "PushEvent", createdAt,
			); err != nil {
				lib.Printf("Warning: insert gha_payloads failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, push.head, err)
				continue
			}
		}
		if ctx.OrphanCommitsGroup && ctx.Debug > 0 {
			lib.Printf("%s/%s: %s push %s: restoring %d of %d commits\n", db, repo, branchName(push.ref), push.head, len(claimed), push.size)
		}

		nPush := 0
		for _, shaNorm := range claimed {
			ci := infoMap[shaNorm]

			authorNameRaw := strings.ReplaceAll(ci.AuthorName, "\x00", "")
			authorEmailRaw := strings.ReplaceAll(ci.AuthorEmail, "\x00", "")
			commNameRaw := strings.ReplaceAll(ci.CommitterName, "\x00", "")
			commEmailRaw := strings.ReplaceAll(ci.CommitterEmail, "\x00", "")
			msgRaw := strings.ReplaceAll(ci.Message, "\x00", "")

			authorName := lib.TruncToBytes(maybeHide(authorNameRaw), 120)
			authorEmail := lib.TruncToBytes(maybeHide(authorEmailRaw), 160)
			msg := lib.TruncToBytes(maybeHide(msgRaw), 0xffff)

			authorID, authorLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, authorNameRaw, authorEmailRaw)
			commID, commLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, commNameRaw, commEmailRaw)

			dupAuthorLogin := authorLogin
			if dupAuthorLogin == "" {
				dupAuthorLogin = authorNameRaw
			}
			dupAuthorLogin = lib.TruncToBytes(maybeHide(dupAuthorLogin), 120)

			dupCommLogin := ""
			if commLogin != "" {
				dupCommLogin = lib.TruncToBytes(maybeHide(commLogin), 120)
			}

			commRoleName := lib.TruncToBytes(maybeHide(commNameRaw), 160)
			commRoleEmail := lib.TruncToBytes(maybeHide(commEmailRaw), 160)

			if _, err := insCommitStmt.Exec(
				shaNorm, eventID, authorName, msg,
				actorID, dupActorLogin, repoID, name, "PushEvent", createdAt,
				authorID, commID, dupAuthorLogin, dupCommLogin,
				authorEmail, commRoleName, commRoleEmail,
			); err != nil {
				lib.Printf("Warning: insert gha_commits failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, shaNorm, err)
				continue
			}

			ev := pushEvent{EventID: eventID, RepoID: repoID, RepoName: name, CreatedAt: createdAt}
			if InsertAuthorRole {
				if err := insertRoles(insRoleStmt, shaNorm, ev, "Author", authorID, authorLogin, lib.TruncToBytes(maybeHide(authorNameRaw), 160), lib.TruncToBytes(maybeHide(authorEmailRaw), 160), maybeHide); err != nil {
					lib.Printf("Warning: insert Author role failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, shaNorm, err)
				}
			}
			if InsertCommitterRole {
				if err := insertRoles(insRoleStmt, shaNorm, ev, "Committer", commID, commLogin, commRoleName, commRoleEmail, maybeHide); err != nil {
					lib.Printf("Warning: insert Committer role failed (db=%s, repo=%s, sha=%s): %v\n", db, repo, shaNorm, err)
				}
			}
			for _, tr := range parseTrailers(ctx, msgRaw) {
				tID, tLogin := lookupActorNameEmailCachedTx(ctx, tx, acache, maybeHide, tr.Name, tr.Email)
				if err := insertRoles(insRoleStmt, shaNorm, ev, tr.Role, tID, tLogin, lib.TruncToBytes(maybeHide(tr.Name), 160), lib.TruncToBytes(maybeHide(tr.Email), 160), maybeHide); err != nil {
					lib.Printf("Warning: insert trailer role failed (db=%s, repo=%s, sha=%s, role=%s): %v\n", db, repo, shaNorm, tr.Role, err)
				}
			}
			nPush++
		}
		if nPush > 0 {
			nRestored += nPush
			eids = append(eids, eventID)
		}
	}

	if err := tx.Commit(); err != nil {
		lib.Printf("Error committing transaction for %s/%s: %v\n", db, repo, err)
		// rolled back - none of the restored rows persisted, so no event ids to postprocess
		return 1, len(shas), 0, nil, err
	}

	if ctx.Debug > 0 {
		lib.Printf("%s/%s: successfully restored %d orphan commits\n", db, repo, nRestored)
	}

	return 1, len(shas), nRestored, eids, nil
}

// selectRepoAliases - historical repo name -> current name for repositories that were renamed.
// Derived from data, not from `gha_repos.alias` (set once at project setup, it goes stale after later renames):
// for every `gha_repos` (id, name) row the newest native GHA event (0 < id < 2^48, so artificial rows written
// by get_repos/ghapi2db never influence the choice; index (repo_id, dup_repo_name, created_at)) is looked up,
// the current name of a repository id is the name with the newest such event and every other name of that id
// maps to it. A name that is current for one id and historical for another one is ambiguous and never mapped.
func selectRepoAliases(con *sql.DB) (map[string]string, error) {
	type newest struct {
		createdAt time.Time
		eventID   int64
		valid     bool
	}
	type named struct {
		name string
		last newest
	}
	out := make(map[string]string)
	rows, err := con.Query(
		`select r.id, r.name, n.created_at, n.id from gha_repos r left join lateral (` +
			`select e.created_at, e.id from gha_events e where e.repo_id = r.id and e.dup_repo_name = r.name ` +
			`and e.id > 0 and e.id < 281474976710656 order by e.created_at desc, e.id desc limit 1) n on true`,
	)
	if err != nil {
		return out, err
	}
	defer func() { _ = rows.Close() }()

	byID := make(map[int64][]named)
	for rows.Next() {
		var (
			repoID    int64
			name      string
			createdAt sql.NullTime
			eventID   sql.NullInt64
		)
		if err := rows.Scan(&repoID, &name, &createdAt, &eventID); err != nil {
			return out, err
		}
		byID[repoID] = append(byID[repoID], named{name: name, last: newest{createdAt.Time, eventID.Int64, createdAt.Valid}})
	}
	if err := rows.Err(); err != nil {
		return out, err
	}

	ambiguous := make(map[string]struct{})
	for _, names := range byID {
		if len(names) < 2 {
			continue
		}
		current := -1
		for i, n := range names {
			if !n.last.valid {
				continue
			}
			if current < 0 || n.last.createdAt.After(names[current].last.createdAt) ||
				(n.last.createdAt.Equal(names[current].last.createdAt) && n.last.eventID > names[current].last.eventID) {
				current = i
			}
		}
		if current < 0 {
			continue
		}
		currentName := names[current].name
		for i, n := range names {
			if i == current {
				continue
			}
			if prev, ok := out[n.name]; ok && prev != currentName {
				ambiguous[n.name] = struct{}{}
			}
			out[n.name] = currentName
		}
	}
	for name := range out {
		if _, ok := out[out[name]]; ok {
			// the current name of one id is a historical name of another one
			ambiguous[name] = struct{}{}
			ambiguous[out[name]] = struct{}{}
		}
	}
	for name := range ambiguous {
		delete(out, name)
	}
	return out, nil
}

func getRepoID(con *sql.DB, repoName string) (int64, error) {
	var repoID int64
	err := con.QueryRow(`select coalesce(max(repo_id), 0) from gha_events where dup_repo_name = $1`, repoName).Scan(&repoID)
	if err != nil {
		return 0, err
	}
	return repoID, nil
}

// gitListCommits - `git log <ref> --format=%H %at --since=YYYY-MM-DD --until=@<unix>`: commits
// whose committer date is inside the window (`since` at day granularity, `until` exact).
func gitListCommits(ctx *lib.Ctx, repoPath, ref string, since, until time.Time) ([]string, map[string]time.Time, error) {
	args := []string{
		"git", "-C", repoPath, "log",
		ref,
		"--format=%H %at",
		"--since=" + lib.ToYMDDate(since),
		"--until=@" + strconv.FormatInt(until.Unix(), 10),
	}

	out, err := lib.ExecCommand(ctx, args, nil)
	if err != nil {
		return []string{}, nil, err
	}

	var shas []string
	dates := make(map[string]time.Time)
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 || !isValidNonZeroSHA(fields[0]) {
			continue
		}
		shas = append(shas, fields[0])
		if len(fields) > 1 {
			if ts, terr := strconv.ParseInt(fields[1], 10, 64); terr == nil {
				dates[normalizeSHA(fields[0])] = time.Unix(ts, 0).UTC()
			}
		}
	}

	return shas, dates, nil
}

// gitListedCommits - the legacy listing (gitListCommits: commits whose committer date is inside
// the window, day granularity) as one-commit pushes: head = the commit, created = its author date.
func gitListedCommits(ctx *lib.Ctx, repoPath, ref string, since, until time.Time) ([]orphanPush, error) {
	shas, dates, err := gitListCommits(ctx, repoPath, ref, since, until)
	if err != nil {
		return nil, err
	}
	pushes := make([]orphanPush, 0, len(shas))
	for _, sha := range shas {
		shaNorm := normalizeSHA(sha)
		dt, ok := dates[shaNorm]
		if !ok {
			lib.Printf("Warning: missing commit date for %s sha %s, skipping\n", repoPath, shaNorm)
			continue
		}
		pushes = append(pushes, orphanPush{head: shaNorm, before: "", ref: ref, created: dt, size: 1, commits: []string{shaNorm}})
	}
	return pushes, nil
}

// gitOriginBranches - `refs/remotes/origin/*` branches (sorted by name, `origin/HEAD` excluded)
// whose tip's committer date is after `since`.
func gitOriginBranches(ctx *lib.Ctx, repoPath string, since time.Time) ([]orphanBranch, error) {
	out, err := lib.ExecCommand(
		ctx,
		[]string{"git", "-C", repoPath, "for-each-ref", "--format=%(refname) %(committerdate:unix)", "refs/remotes/origin/"},
		nil,
	)
	if err != nil {
		return nil, err
	}
	var branches []orphanBranch
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) != 2 || fields[0] == "refs/remotes/origin/HEAD" || !strings.HasPrefix(fields[0], "refs/remotes/origin/") {
			continue
		}
		ts, terr := strconv.ParseInt(fields[1], 10, 64)
		if terr != nil || ts <= since.Unix() {
			continue
		}
		branches = append(branches, orphanBranch{ref: fields[0], name: branchName(fields[0])})
	}
	return branches, nil
}

// gitLandedCommits - commits that became reachable from `branch` after `since` and not later
// than `until`, grouped by the first-parent step that brought them in (the GHA PushEvent shape).
// The tip is the branch's first-parent tip as of `until` (`git rev-list -1 --first-parent
// --before=…`; nothing landed inside the window when there is none), the boundary its tip as of
// `since`; when there is no boundary (young repository) everything reachable from the tip landed
// inside the window. Pushes are returned oldest first, commits inside a push in `git log` order
// (newest first).
func gitLandedCommits(ctx *lib.Ctx, repoPath string, branch orphanBranch, since, until time.Time) ([]orphanPush, error) {
	out, err := lib.ExecCommand(ctx, []string{"git", "-C", repoPath, "rev-parse", "--verify", "--quiet", branch.ref + "^{commit}"}, nil)
	if err != nil {
		return nil, err
	}
	tip := normalizeSHA(strings.TrimSpace(out))
	if !isValidNonZeroSHA(tip) {
		return nil, fmt.Errorf("cannot resolve %s: %q", branch.ref, strings.TrimSpace(out))
	}

	out, err = lib.ExecCommand(
		ctx,
		[]string{"git", "-C", repoPath, "rev-list", "-1", "--first-parent", "--before=@" + strconv.FormatInt(until.Unix(), 10), branch.ref},
		nil,
	)
	if err != nil {
		return nil, err
	}
	tip = normalizeSHA(strings.TrimSpace(out))
	if !isValidNonZeroSHA(tip) {
		// every first-parent commit of the branch is newer than the horizon
		return nil, nil
	}

	out, err = lib.ExecCommand(
		ctx,
		[]string{"git", "-C", repoPath, "rev-list", "-1", "--first-parent", "--before=@" + strconv.FormatInt(since.Unix(), 10), branch.ref},
		nil,
	)
	if err != nil {
		return nil, err
	}
	boundary := normalizeSHA(strings.TrimSpace(out))
	rangeSpec := tip
	if isValidNonZeroSHA(boundary) {
		if boundary == tip {
			return nil, nil
		}
		rangeSpec = boundary + ".." + tip
	}

	out, err = lib.ExecCommand(ctx, []string{"git", "-C", repoPath, "log", "--format=%H %P %ct", rangeSpec}, nil)
	if err != nil {
		return nil, err
	}
	type landed struct {
		parents []string
		created time.Time
		order   int
	}
	commits := make(map[string]landed)
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) < 2 || !isValidNonZeroSHA(fields[0]) {
			continue
		}
		ts, terr := strconv.ParseInt(fields[len(fields)-1], 10, 64)
		if terr != nil {
			continue
		}
		parents := make([]string, 0, len(fields)-2)
		for _, p := range fields[1 : len(fields)-1] {
			if isValidNonZeroSHA(p) {
				parents = append(parents, normalizeSHA(p))
			}
		}
		commits[normalizeSHA(fields[0])] = landed{parents: parents, created: time.Unix(ts, 0).UTC(), order: len(commits)}
	}
	if _, ok := commits[tip]; !ok {
		return nil, nil
	}

	// First-parent steps from the tip down to the boundary, oldest first.
	var steps []string
	for sha := tip; ; {
		c, ok := commits[sha]
		if !ok {
			break
		}
		steps = append(steps, sha)
		if len(c.parents) == 0 {
			break
		}
		sha = c.parents[0]
	}
	reverseStringsInPlace(steps)

	// A commit belongs to the oldest step it is reachable from: `<previous step>..<step>`.
	assigned := make(map[string]struct{}, len(commits))
	pushes := make([]orphanPush, 0, len(steps))
	for _, step := range steps {
		var group []string
		stack := []string{step}
		for len(stack) > 0 {
			sha := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			c, ok := commits[sha]
			if !ok {
				continue
			}
			if _, done := assigned[sha]; done {
				continue
			}
			assigned[sha] = struct{}{}
			group = append(group, sha)
			stack = append(stack, c.parents...)
		}
		sort.Slice(group, func(i, j int) bool { return commits[group[i]].order < commits[group[j]].order })
		before := ""
		if len(commits[step].parents) > 0 {
			before = commits[step].parents[0]
		}
		pushes = append(pushes, orphanPush{
			head:    step,
			before:  before,
			ref:     pushRef(branch.ref),
			created: commits[step].created,
			size:    len(group),
			commits: group,
		})
	}
	return pushes, nil
}

func gitDefaultRef(ctx *lib.Ctx, repoPath string) (string, error) {
	out, err := lib.ExecCommand(ctx, []string{"git", "-C", repoPath, "symbolic-ref", "refs/remotes/origin/HEAD"}, nil)
	if err != nil {
		return "", err
	}

	ref := strings.TrimSpace(out)
	if strings.HasPrefix(ref, "ref: ") {
		ref = strings.TrimPrefix(ref, "ref: ")
	}
	return ref, nil
}

// errEmptyClone - the clone has no commits at all (a clone of an empty GitHub repository)
var errEmptyClone = errors.New("empty clone")

// gitHasCommits - false when HEAD is unborn (no commits in the clone)
func gitHasCommits(ctx *lib.Ctx, repoPath string) bool {
	_, err := lib.ExecCommand(ctx, []string{"git", "-C", repoPath, "rev-parse", "--verify", "--quiet", "HEAD"}, nil)
	return err == nil
}

// orphanEventCheck - how eventID relates to the push (repo, head): exists = the same push already
// has a row (an earlier run or a legacy one-event-per-commit row; its created_at is returned so the
// remaining commits join it), conflict = a different event owns the id (hash collision - type, repo
// or payload head differ). created_at is not part of the identity: the legacy shape stamped the
// author date, the push shape stamps the landing time.
func orphanEventCheck(tx *sql.Tx, eventID int64, repo, sha string) (bool, bool, time.Time, error) {
	var eType, eRepo string
	var eDt time.Time
	var head *string
	err := tx.QueryRow(
		`select e.type, e.dup_repo_name, e.created_at, p.head from gha_events e left join gha_payloads p on p.event_id = e.id where e.id = $1`,
		eventID,
	).Scan(&eType, &eRepo, &eDt, &head)
	if err == sql.ErrNoRows {
		return false, false, time.Time{}, nil
	}
	if err != nil {
		return false, false, time.Time{}, err
	}
	if eType != "PushEvent" || eRepo != repo || head == nil || *head != sha {
		lib.Printf("orphan event id %d conflict: existing (%s, %s, %v), skipping\n", eventID, eType, eRepo, eDt)
		return true, true, eDt, nil
	}
	return true, false, eDt, nil
}
