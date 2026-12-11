package main

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lib "github.com/cncf/devstatscode"
	"github.com/google/go-github/v38/github"
)

// gSharedAffsDB/gSharedAffsCtx - direct connection to the shared affiliations DB (GHA2DB_AFFILIATIONS_DB)
var (
	gSharedAffsDB  *sql.DB
	gSharedAffsCtx *lib.Ctx
)

func execAffsUpsert(tx *sql.Tx, ctx *lib.Ctx, query string, args ...interface{}) {
	if gSharedAffsDB != nil {
		lib.ExecSQLWithErr(gSharedAffsDB, gSharedAffsCtx, query, args...)
		return
	}
	lib.ExecSQLTxWithErr(tx, ctx, query, args...)
}

// getAPIParams connects to GitHub and Postgres
// Returns list of repositories to process by the pass, how many the heartbeat skipped (-1: not gated)
// and the recent date to fetch data from
// Default scope: every tracked repository (gha_repos, one current name per id) gated per pass by the
// GraphQL heartbeat; GHA2DB_GHAPI_RECENT_REPOS_ONLY restores the legacy scope: repositories with
// events in the recent repos range, no heartbeat
func getAPIParams(ctx *lib.Ctx, pass apiPass) (repos []string, skipped int, isSingleRepo bool, singleRepo string, gctx context.Context, gcs []*github.Client, c *sql.DB, recentDt time.Time) {
	// Connect to GitHub API
	gctx, gcs = lib.GHClient(ctx)

	// Connect to Postgres DB
	c = lib.PgConn(ctx)

	recentDt = lib.GetDateAgo(c, ctx, lib.HourStart(time.Now()), ctx.RecentRange)

	// Single repo mode
	singleRepo = os.Getenv("REPO")
	if singleRepo != "" {
		isSingleRepo = true
	}

	if ctx.GHAPIAllRepos {
		repos, skipped = scopeRepos(gctx, ctx, c, pass, recentDt)
		return
	}
	skipped = -1

	// Get list of repositories to process
	recentReposDt := lib.GetDateAgo(c, ctx, lib.HourStart(time.Now()), ctx.RecentReposRange)
	reposA, rids := lib.GetRecentRepos(c, ctx, recentReposDt)
	if ctx.Debug > 0 {
		lib.Printf("Repos to process from %v: %v\n", recentReposDt, reposA)
	}
	// Repos can have the same ID with diffrent names
	// But they also have the same name with different IDs
	// We first need to put all repo names with unique IDs
	// And then make this names list unique as well
	ridsM := make(map[int64]struct{})
	reposM := make(map[string]struct{})
	for i := range rids {
		rid := rids[i]
		_, ok := ridsM[rid]
		if !ok {
			reposM[reposA[i]] = struct{}{}
			ridsM[rid] = struct{}{}
		}
	}
	for repo := range reposM {
		repos = append(repos, repo)
	}
	if ctx.Debug > 0 {
		lib.Printf("Unique repos: %v\n", repos)
	}

	return
}

// issueEventRepo - the repository name an issue event of the given time is stored under: the name the repository
// had then (lib.RepoNameAt), as long as that name still resolves to the same repository id - the artificial
// events take the repository id from the name
func issueEventRepo(c *sql.DB, ctx *lib.Ctx, orgRepo string, dt time.Time) string {
	repoID, orgID, _, ok := lib.CurrentRepoID(c, ctx, orgRepo)
	if !ok || repoID <= 0 {
		return orgRepo
	}
	var oid interface{}
	if orgID != nil {
		oid = *orgID
	}
	name, _, renamed := lib.RepoNameAt(c, ctx, repoID, orgRepo, oid, dt)
	if !renamed {
		return orgRepo
	}
	if rid, _, _, ok := lib.CurrentRepoID(c, ctx, name); !ok || rid != repoID {
		return orgRepo
	}
	return name
}

// getEnrichCommitsDateRange return last enriched commits date
func getEnrichCommitsDateRange(c *sql.DB, ctx *lib.Ctx, repo string) (dtf time.Time, dtt time.Time, ok bool) {
	var pdt *time.Time
	rows := lib.QuerySQLWithErr(
		c,
		ctx,
		fmt.Sprintf(
			"select coalesce(max(dup_created_at), "+
				"(select min(dup_created_at) from gha_commits where dup_repo_name = %s)) "+
				"from gha_commits where author_email != '' and dup_repo_name = %s",
			lib.NValue(1),
			lib.NValue(2),
		),
		repo,
		repo,
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&pdt))
		if pdt == nil {
			if ctx.Debug > 0 {
				lib.Printf("%s: no date from\n", repo)
			}
			return
		}
		dtf = pdt.Add(time.Minute * time.Duration(-2))
	}
	lib.FatalOnError(rows.Err())
	rows = lib.QuerySQLWithErr(
		c,
		ctx,
		fmt.Sprintf(
			"select max(dup_created_at) from gha_commits where dup_repo_name = %s",
			lib.NValue(1),
		),
		repo,
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&pdt))
		if pdt == nil {
			if ctx.Debug > 0 {
				lib.Printf("%s: no date to\n", repo)
			}
			return
		}
		dtt = pdt.Add(time.Minute * time.Duration(2))
	}
	lib.FatalOnError(rows.Err())
	if ctx.Debug > 0 {
		lib.Printf("%s: %s - %s\n", repo, lib.ToYMDHMSDate(dtf), lib.ToYMDHMSDate(dtt))
	}
	ok = true
	return
}

// Search for given actor using his/her login
// If not found, return hash as its ID
func lookupActorTx(con *sql.Tx, ctx *lib.Ctx, login string, maybeHide func(string) string) int {
	hlogin := maybeHide(login)
	rows := lib.QuerySQLTxWithErr(
		con,
		ctx,
		fmt.Sprintf(
			"select id from gha_actors where login=%s union select id from "+
				"gha_actors where lower(login)=%s order by id desc limit 1",
			lib.NValue(1),
			lib.NValue(2),
		),
		hlogin,
		strings.ToLower(hlogin),
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	aid := 0
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&aid))
	}
	lib.FatalOnError(rows.Err())
	if aid == 0 {
		aid = lib.HashStrings([]string{login})
	}
	return aid
}

// Inserts single GHA Actor
func insertActorTx(con *sql.Tx, ctx *lib.Ctx, aid int64, login, name string, maybeHide func(string) string) {
	lib.InsertActorTx(
		con,
		ctx,
		aid,
		maybeHide(login),
		maybeHide(lib.TruncToBytes(name, 120)),
	)
}

// processCommit - logic to enrich commit
func processCommit(c *sql.DB, ctx *lib.Ctx, commit *github.RepositoryCommit, maybeHide func(string) string) {
	// Check required fields
	if commit.Commit == nil {
		lib.Fatalf("Nil Commit: %+v\n", commit)
		return
	}

	// Start transaction for data possibly shared between events
	tx, err := c.Begin()
	lib.FatalOnError(err)

	// Shortcuts
	// SHA
	cSHA := *commit.SHA

	// Committer
	committerID := int64(0)
	committerLogin := ""
	if commit.Committer != nil && commit.Committer.ID != nil {
		committerID = *commit.Committer.ID
	}
	if commit.Committer != nil && commit.Committer.Login != nil {
		committerLogin = *commit.Committer.Login
	}
	committerName := *commit.Commit.Committer.Name
	committerEmail := *commit.Commit.Committer.Email
	// committerDate := *commit.Commit.Committer.Date

	// Author
	authorID := int64(0)
	authorLogin := ""
	if commit.Author != nil && commit.Author.ID != nil {
		authorID = *commit.Author.ID
	}
	if commit.Author != nil && commit.Author.Login != nil {
		authorLogin = *commit.Author.Login
	}
	authorName := *commit.Commit.Author.Name
	authorEmail := *commit.Commit.Author.Email
	authorDate := *commit.Commit.Author.Date

	//lib.Printf("%s %v %v\n", cSHA, authorDate, committerDate)
	// Check if we already have this commit
	strAuthorDate := lib.ToYMDHMSDate(authorDate)
	rows := lib.QuerySQLTxWithErr(
		tx,
		ctx,
		fmt.Sprintf(
			"select sha, author_name, dup_created_at "+
				"from gha_commits where sha = %s "+
				"order by abs(extract(epoch from %s - dup_created_at)) "+
				"limit 1",
			lib.NValue(1),
			lib.NValue(2),
		),
		cSHA,
		strAuthorDate,
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	sha := ""
	currentAuthorName := ""
	var createdAt time.Time
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&sha, &currentAuthorName, &createdAt))
	}
	lib.FatalOnError(rows.Err())
	if sha != "" && ctx.Debug > 1 {
		lib.Printf("GHA GHAPI time difference for sha %s: %v\n", cSHA, createdAt.Sub(authorDate))
	}

	// Get existing committer & author, it is possible that we don't have them yet
	newCommitterID := int64(0)
	if committerLogin != "" {
		newCommitterID = int64(lookupActorTx(tx, ctx, committerLogin, maybeHide))
	}
	newAuthorID := int64(0)
	if authorLogin != "" {
		newAuthorID = committerID
		if authorLogin != committerLogin {
			newAuthorID = int64(lookupActorTx(tx, ctx, authorLogin, maybeHide))
		}
	}

	// Compare to what we currently have, eventually warn and insert new
	// The actor rows are ensured for every commit whose author/committer emails and names are
	// recorded below (also for commits not present in gha_commits), otherwise those identity rows
	// reference a missing actor and are unusable (gha_actors_emails/names → gha_actors)
	if committerLogin != "" && newCommitterID != committerID {
		if ctx.Debug > 0 {
			lib.Printf("DB Committer ID: %d != API Committer ID: %d, sha: %s, login: %s\n", newCommitterID, committerID, cSHA, committerLogin)
		}
		insertActorTx(tx, ctx, committerID, committerLogin, committerName, maybeHide)
	}
	if authorLogin != "" && authorLogin != committerLogin && newAuthorID != authorID {
		if ctx.Debug > 0 {
			lib.Printf("DB Author ID: %d != API Author ID: %d, SHA: %s, login: %s\n", newAuthorID, authorID, cSHA, authorLogin)
		}
		insertActorTx(tx, ctx, authorID, authorLogin, authorName, maybeHide)
	}

	// Same author?
	if sha != "" && currentAuthorName != authorName {
		lib.Printf("Author name mismatch API: %s, DB: %s, SHA: %s\n", authorName, currentAuthorName, cSHA)
	}

	// If we have that commit, update (enrich) it.
	if sha == "" {
		sha = *commit.SHA
		if ctx.Debug > 1 {
			lib.Printf("SHA %s not found\n", sha)
		}
	} else {
		cols := []string{
			"author_name=" + lib.NValue(1),
			"author_email=" + lib.NValue(2),
			"committer_name=" + lib.NValue(3),
			"committer_email=" + lib.NValue(4),
		}
		vals := lib.AnyArray{
			maybeHide(lib.TruncToBytes(authorName, 160)),
			maybeHide(lib.TruncToBytes(authorEmail, 160)),
			maybeHide(lib.TruncToBytes(committerName, 160)),
			maybeHide(lib.TruncToBytes(committerEmail, 160)),
		}
		nVal := 5
		if committerLogin != "" {
			cols = append(cols, "committer_id="+lib.NValue(nVal))
			vals = append(vals, committerID)
			nVal++
			cols = append(cols, "dup_committer_login="+lib.NValue(nVal))
			vals = append(vals, maybeHide(lib.TruncToBytes(committerLogin, 160)))
			nVal++
		}
		if authorLogin != "" {
			cols = append(cols, "author_id="+lib.NValue(nVal))
			vals = append(vals, authorID)
			nVal++
			cols = append(cols, "dup_author_login="+lib.NValue(nVal))
			vals = append(vals, maybeHide(lib.TruncToBytes(authorLogin, 160)))
			nVal++
		}
		vals = append(vals, sha)
		vals = append(vals, createdAt)
		query := "update gha_commits set " + strings.Join(cols, ", ")
		query += " where sha=" + lib.NValue(nVal) + " and dup_created_at=" + lib.NValue(nVal+1)
		lib.ExecSQLTxWithErr(tx, ctx, query, vals...)
	}

	// Author email
	// The identity rows are only recorded for commits GitHub attached a user to: an author/committer
	// without a GitHub user has id 0 and its e-mails/names would pile up under the placeholder actor 0
	// (bug 66: thousands of such rows per database, unusable for affiliations)
	mEmail := maybeHide(lib.TruncToBytes(authorEmail, 120))
	if authorID != 0 {
		execAffsUpsert(
			tx,
			ctx,
			fmt.Sprintf(
				"insert into gha_actors_emails(actor_id, email, origin) %s on conflict(actor_id, email) "+
					"do update set origin = 1 where gha_actors_emails.actor_id = %s "+
					"and gha_actors_emails.email = %s",
				lib.NValues(3),
				lib.NValue(4),
				lib.NValue(5),
			),
			lib.AnyArray{authorID, mEmail, 1, authorID, mEmail}...,
		)
	}
	// Committer email
	if committerID != 0 && committerEmail != authorEmail {
		mEmail = maybeHide(lib.TruncToBytes(committerEmail, 120))
		execAffsUpsert(
			tx,
			ctx,
			fmt.Sprintf(
				"insert into gha_actors_emails(actor_id, email, origin) %s on conflict(actor_id, email) "+
					"do update set origin = 1 where gha_actors_emails.actor_id = %s "+
					"and gha_actors_emails.email = %s",
				lib.NValues(3),
				lib.NValue(4),
				lib.NValue(5),
			),
			lib.AnyArray{committerID, mEmail, 1, committerID, mEmail}...,
		)
	}
	// Author name
	mName := maybeHide(lib.TruncToBytes(authorName, 120))
	if authorID != 0 {
		execAffsUpsert(
			tx,
			ctx,
			fmt.Sprintf(
				"insert into gha_actors_names(actor_id, name, origin) %s on conflict(actor_id, name) "+
					"do update set origin = 1 where gha_actors_names.actor_id = %s "+
					"and gha_actors_names.name = %s",
				lib.NValues(3),
				lib.NValue(4),
				lib.NValue(5),
			),
			lib.AnyArray{authorID, mName, 1, authorID, mName}...,
		)
	}
	// Committer name
	if committerID != 0 && committerName != authorName {
		mName = maybeHide(lib.TruncToBytes(committerName, 120))
		execAffsUpsert(
			tx,
			ctx,
			fmt.Sprintf(
				"insert into gha_actors_names(actor_id, name, origin) %s on conflict(actor_id, name) "+
					"do update set origin = 1 where gha_actors_names.actor_id = %s "+
					"and gha_actors_names.name = %s",
				lib.NValues(3),
				lib.NValue(4),
				lib.NValue(5),
			),
			lib.AnyArray{committerID, mName, 1, committerID, mName}...,
		)
	}

	// Final commit
	// lib.FatalOnError(tx.Rollback())
	lib.FatalOnError(tx.Commit())
}

// maxCommitsBySHA - at most this many id-less commits of one repository are fetched by SHA per run
const maxCommitsBySHA = 1000

// bySHAStats - counters of the by-SHA commits enrichment
type bySHAStats struct {
	calls      int
	idless     int
	authors    int
	committers int
}

func (st *bySHAStats) merge(o bySHAStats) {
	st.calls += o.calls
	st.idless += o.idless
	st.authors += o.authors
	st.committers += o.committers
}

// enrichCommitsBySHA - the recent gha_commits rows of the repository without an author or committer GitHub id
// are fetched one by one (GET /repos/{org}/{repo}/commits/{sha}) and enriched with processCommit. The listing
// (ListCommits) only covers the default branch inside the autofetch window, so the commits GHA (PushEvents) or
// get_repos (all branches, the commit dates) delivered outside it never got their GitHub ids - since GHA stopped
// delivering commits (2024-10) that is most of them (allprj: 5-12 % of the daily commits, kubernetes: ~1 %).
// A commit whose author/committer has no GitHub user keeps id 0 and is retried on every run inside the recent range.
func enrichCommitsBySHA(gc *ghClients, c *sql.DB, ctx *lib.Ctx, org, repo, orgRepo string, recentDt time.Time, maybeHide func(string) string) (st bySHAStats) {
	rows := lib.QuerySQLWithErr(
		c,
		ctx,
		fmt.Sprintf(
			"select sha from gha_commits where dup_repo_name = %s and dup_created_at >= %s "+
				"and (coalesce(author_id, 0) = 0 or coalesce(committer_id, 0) = 0) "+
				"group by sha order by max(dup_created_at) desc, sha limit %d",
			lib.NValue(1),
			lib.NValue(2),
			maxCommitsBySHA+1,
		),
		orgRepo,
		recentDt,
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	shas := []string{}
	sha := ""
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&sha))
		shas = append(shas, sha)
	}
	lib.FatalOnError(rows.Err())
	if len(shas) == 0 {
		return
	}
	if len(shas) > maxCommitsBySHA {
		lib.Printf("%s: more than %d recent commits without author/committer id, fetching the newest %d by SHA\n", orgRepo, maxCommitsBySHA, maxCommitsBySHA)
		shas = shas[:maxCommitsBySHA]
	} else if ctx.Debug > 0 {
		lib.Printf("%s: %d recent commits without author/committer id, fetching by SHA\n", orgRepo, len(shas))
	}
	st.idless = len(shas)
	// the files list is not needed (per_page=1 keeps the answers small)
	opt := &github.ListOptions{PerPage: 1}
	for _, sha := range shas {
		var commit *github.RepositoryCommit
		got := false
		info := fmt.Sprintf("%s: commit %s", orgRepo, sha)
		apiPage(ctx, info, func() (*github.Response, bool, error) {
			commit = nil
			st.calls++
			resp, err := gc.do(func(cl *github.Client) (r *github.Response, e error) {
				commit, r, e = cl.Repositories.GetCommit(gc.gctx, org, repo, sha, opt)
				return
			})
			if resp != nil && (resp.StatusCode == 404 || resp.StatusCode == 410) {
				lib.Printf("Warning: commit not found: %s %s\n", orgRepo, sha)
			}
			got = err == nil && commit != nil
			return resp, false, err
		})
		if !got {
			continue
		}
		if commit.Author != nil && commit.Author.ID != nil {
			st.authors++
		}
		if commit.Committer != nil && commit.Committer.ID != nil {
			st.committers++
		}
		if ctx.Debug > 1 {
			lib.Printf("%s: commit %s by SHA: author %s, committer %s\n", orgRepo, sha, commit.Author.GetLogin(), commit.Committer.GetLogin())
		}
		processCommit(c, ctx, commit, maybeHide)
	}
	return
}

// Some debugging options (environment variables)
// You can set:
// REPO=full_repo_name
// DTFROM=datetime 'YYYY-MM-DD hh:mm:ss.uuuuuu"
// To use DTFROM make sure you set GHA2DB_RECENT_RANGE to cover that range too.
func syncCommits(ctx *lib.Ctx) {
	// Get common params
	repos, skipped, isSingleRepo, singleRepo, gctx, gc, c, recentDt := getAPIParams(ctx, passCommits)
	defer func() { lib.FatalOnError(c.Close()) }()

	// Date range mode
	var (
		dateRangeFrom *time.Time
		dateRangeTo   *time.Time
	)
	isDateRange := false
	dateRangeFromS := os.Getenv("DTFROM")
	dateRangeToS := os.Getenv("DTTO")
	if dateRangeFromS != "" {
		tmp := lib.TimeParseAny(dateRangeFromS)
		dateRangeFrom = &tmp
		isDateRange = true
	}
	if dateRangeToS != "" {
		tmp := lib.TimeParseAny(dateRangeToS)
		dateRangeTo = &tmp
		isDateRange = true
	}

	// Process commits in parallel
	thrN := lib.GetThreadsNum(ctx)
	maxThreads := 16
	if maxThreads > thrN {
		maxThreads = thrN
	}
	allowedThrN := maxThreads
	var thrMutex = &sync.Mutex{}
	apiCalls := 0
	var apiCallsMutex = &sync.Mutex{}
	// the by-SHA enrichment picks the token per request (bug 65)
	gcp := newGHClients(gctx, ctx, gc)
	bySHA := bySHAStats{}
	ch := make(chan bool)
	nThreads := 0
	dtStart := time.Now()
	lastTime := dtStart
	checked := 0
	nRepos := len(repos)
	lib.Printf("ghapi2db.go: Processing %d repos%s - GHAPI commits part\n", nRepos, scopeSuffix(skipped))

	opt := &github.CommitsListOptions{
		Since: recentDt,
		// SHA:    "s",
		// Path:   "p",
		// Author: "a",
	}
	opt.PerPage = 100
	if isDateRange {
		if dateRangeFrom != nil {
			opt.Since = *dateRangeFrom
		}
		if dateRangeTo != nil {
			opt.Until = *dateRangeTo
		}
	}
	for _, orgRepo := range repos {
		go func(ch chan bool, orgRepo string) {
			if isSingleRepo && orgRepo != singleRepo {
				ch <- false
				return
			}
			ary := strings.Split(orgRepo, "/")
			if len(ary) < 2 {
				ch <- false
				return
			}
			org := ary[0]
			repo := ary[1]
			if org == "" || repo == "" {
				ch <- false
				return
			}
			thDtStart := time.Now()
			thLastTime := dtStart
			// To handle GDPR
			maybeHide := lib.MaybeHideFunc(lib.GetHidden(ctx, lib.HideCfgFile))
			// Need deep copy - threads (each goroutine advances its own Page)
			coptCopy := *opt
			copt := &coptCopy
			// No DTFROM/DTTO set and no GHA2DB_NO_AUTOFETCHCOMMITS
			// the commits of a repository the heartbeat found renamed are still stored under its database name
			dbRepo := scopeDBName(orgRepo)
			if !isDateRange && ctx.AutoFetchCommits {
				dtf, dtt, ok := getEnrichCommitsDateRange(c, ctx, dbRepo)
				if !ok {
					ch <- false
					return
				}
				copt = &github.CommitsListOptions{
					Since:  dtf,
					Until:  dtt,
					SHA:    opt.SHA,
					Path:   opt.Path,
					Author: opt.Author,
				}
				copt.PerPage = opt.PerPage
			}
			var (
				err      error
				commits  []*github.RepositoryCommit
				response *github.Response
			)
			nPages := 0
			// Synchronize go routine
			// start infinite for (paging)
			for {
				got := false
				// tries that ended with a server, transport or unknown error
				failed := 0
				/// start trials
				for tr := 0; tr < ctx.MaxGHAPIRetry; tr++ {
					hint, _, rem, waitPeriod := lib.GetRateLimits(gctx, ctx, gc, true)
					if ctx.GitHubDebug > 0 {
						lib.Printf("Repo commits Try: %d, rem: %+v, waitPeriod: %+v, hint: %d\n", tr, rem, waitPeriod, hint)
					}
					if rem[hint] <= ctx.MinGHAPIPoints {
						if waitPeriod[hint].Seconds() <= float64(ctx.MaxGHAPIWaitSeconds) {
							if ctx.GitHubDebug > 0 {
								lib.Printf("API limit reached while getting commits data, waiting %v (%d)\n", waitPeriod[hint], tr)
							}
							time.Sleep(time.Duration(1) * time.Second)
							time.Sleep(waitPeriod[hint])
							continue
						} else {
							if ctx.GHAPIErrorIsFatal {
								lib.Fatalf("API limit reached while getting commits data, aborting, don't want to wait %v", waitPeriod[hint])
								os.Exit(1)
							} else {
								lib.Printf("Error: API limit reached while getting commits data, aborting, don't want to wait %v\n", waitPeriod[hint])
								ch <- false
								return
							}
						}
					}
					nPages++
					if ctx.GitHubDebug > 0 {
						lib.Printf("API call for commits %s (%d), remaining GHAPI points %+v, hint: %d\n", orgRepo, nPages, rem, hint)
					}
					apiCallsMutex.Lock()
					apiCalls++
					apiCallsMutex.Unlock()
					// the token is picked per request (bug 65): hint is the /rate_limit view for the logs only
					response, err = gcp.do(func(cl *github.Client) (resp *github.Response, e error) {
						commits, resp, e = cl.Repositories.ListCommits(gctx, org, repo, copt)
						return
					})
					res := lib.ClassifyPossibleError(err, orgRepo, "Repositories.ListCommits")
					if res != "" {
						if res == lib.Abuse {
							wait := time.Duration(int(math.Pow(2.0, float64(tr+3)))) * time.Second
							thrMutex.Lock()
							if ctx.GitHubDebug > 0 {
								lib.Printf("GitHub API abuse detected (issues events), wait %v\n", wait)
							}
							if allowedThrN > 1 {
								allowedThrN--
								if ctx.GitHubDebug > 0 {
									lib.Printf("Lower threads limit (issues events): %d/%d\n", nThreads, allowedThrN)
								}
							}
							thrMutex.Unlock()
							time.Sleep(wait)
						}
						if res == lib.NotFound {
							lib.Printf("Warning: not found: %s/%s\n", org, repo)
							ch <- false
							return
						}
						if res == lib.ServerError || res == lib.APIError {
							failed++
							if !apiRetryAllowed() {
								break
							}
							apiRetryWait(ctx, tr+1)
						}
						continue
					} else {
						thrMutex.Lock()
						if allowedThrN < maxThreads {
							allowedThrN++
							if ctx.GitHubDebug > 0 {
								lib.Printf("Rise threads limit (issues events): %d/%d\n", nThreads, allowedThrN)
							}
						}
						thrMutex.Unlock()
					}
					if failed > 0 {
						lib.Printf("Recovered (Repositories.ListCommits) for %v after %d retries\n", orgRepo, failed)
					}
					got = true
					break
				}
				/// end trials
				if !got {
					if ctx.GHAPIErrorIsFatal {
						lib.Fatalf("GetRateLimit call failed %d times while getting events, aborting", ctx.MaxGHAPIRetry)
						os.Exit(2)
					} else {
						lib.Printf("Error: GetRateLimit call failed %d times while getting events, aborting\n", ctx.MaxGHAPIRetry)
						if failed > 0 {
							apiFailed(orgRepo + " commits")
						}
						ch <- false
						return
					}
				}
				// Process commits
				if ctx.Debug > 0 {
					lib.Printf("%s: processing %d commits, page %d\n", orgRepo, len(commits), nPages)
				}
				for _, commit := range commits {
					processCommit(c, ctx, commit, maybeHide)
				}
				hint, _, thRem, thWait := lib.GetRateLimits(gctx, ctx, gc, true)
				lib.ProgressInfo(0, 0, thDtStart, &thLastTime, time.Duration(10)*time.Second, fmt.Sprintf("%s page %d, API points: %+v, resets in: %+v, hint: %d", orgRepo, nPages, thRem, thWait, hint))
				// Handle paging
				if response.NextPage == 0 {
					break
				}
				copt.Page = response.NextPage
			}
			// end infinite for (paging)
			// The commits the listing did not cover (other branches, dates before the autofetch window)
			// are fetched by SHA (not in the DTFROM/DTTO debugging mode)
			if !isDateRange {
				st := enrichCommitsBySHA(gcp, c, ctx, org, repo, dbRepo, recentDt, maybeHide)
				apiCallsMutex.Lock()
				bySHA.merge(st)
				apiCallsMutex.Unlock()
			}
			ch <- true
		}(ch, orgRepo)
		nThreads++
		for nThreads >= allowedThrN {
			<-ch
			nThreads--
			checked++
			// Get RateLimits info
			hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gc, true)
			lib.ProgressInfo(checked, nRepos, dtStart, &lastTime, time.Duration(10)*time.Second, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
		}
	}
	// Usually all work happens on '<-ch'
	if ctx.Debug > 0 {
		lib.Printf("Final GHAPI threads join\n")
	}
	for nThreads > 0 {
		<-ch
		nThreads--
		checked++
		// Get RateLimits info
		hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gc, true)
		lib.ProgressInfo(checked, nRepos, dtStart, &lastTime, time.Duration(10)*time.Second, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
	}
	lib.Printf("GH Commits API calls: %d\n", apiCalls)
	lib.Printf("GH Commits by SHA API calls: %d, id-less commits: %d, with author: %d, with committer: %d\n", bySHA.calls, bySHA.idless, bySHA.authors, bySHA.committers)
}

// Some debugging options (environment variables)
// You can set:
// REPO=full_repo_name
// DTFROM=datetime 'YYYY-MM-DD hh:mm:ss.uuuuuu"
// DTTO=datetime 'YYYY-MM-DD hh:mm:ss.uuuuuu"
// MILESTONE=milestone name
// ISSUE="issue_number"
// To use DTFROM and DTTO make sure you set GHA2DB_RECENT_RANGE to cover that range too.
func syncEvents(ctx *lib.Ctx) {
	// Get common params
	repos, skipped, isSingleRepo, singleRepo, gctx, gc, c, recentDt := getAPIParams(ctx, passEvents)
	defer func() { lib.FatalOnError(c.Close()) }()
	// the token is picked per request (bug 65): the /rate_limit hint is for the pre-checks and the logs only
	gcp := newGHClients(gctx, ctx, gc)

	// Date range mode
	var (
		dateRangeFrom *time.Time
		dateRangeTo   *time.Time
	)
	isDateRange := false
	dateRangeFromS := os.Getenv("DTFROM")
	dateRangeToS := os.Getenv("DTTO")
	if dateRangeFromS != "" {
		tmp := lib.TimeParseAny(dateRangeFromS)
		dateRangeFrom = &tmp
		isDateRange = true
	}
	if dateRangeToS != "" {
		tmp := lib.TimeParseAny(dateRangeToS)
		dateRangeTo = &tmp
		isDateRange = true
	}

	// Single milestone mode
	isSingleMilestone := false
	singleMilestone := os.Getenv("MILESTONE")
	if singleMilestone != "" {
		isSingleMilestone = true
	}

	// Single issue mode
	isSingleIssue := false
	singleIssue := 0
	sSingleIssue := os.Getenv("ISSUE")
	if sSingleIssue != "" {
		var err error
		singleIssue, err = strconv.Atoi(sSingleIssue)
		if err == nil {
			isSingleIssue = true
		}
	}

	// Specify list of events to process
	eventTypes := make(map[string]struct{})
	eventTypes["closed"] = struct{}{}
	eventTypes["merged"] = struct{}{}
	eventTypes["referenced"] = struct{}{}
	eventTypes["reopened"] = struct{}{}
	eventTypes["locked"] = struct{}{}
	eventTypes["unlocked"] = struct{}{}
	eventTypes["renamed"] = struct{}{}
	eventTypes["mentioned"] = struct{}{}
	eventTypes["assigned"] = struct{}{}
	eventTypes["unassigned"] = struct{}{}
	eventTypes["labeled"] = struct{}{}
	eventTypes["unlabeled"] = struct{}{}
	eventTypes["milestoned"] = struct{}{}
	eventTypes["demilestoned"] = struct{}{}
	eventTypes["subscribed"] = struct{}{}
	eventTypes["unsubscribed"] = struct{}{}
	eventTypes["head_ref_deleted"] = struct{}{}
	eventTypes["head_ref_restored"] = struct{}{}
	eventTypes["review_requested"] = struct{}{}
	eventTypes["review_dismissed"] = struct{}{}
	eventTypes["review_request_removed"] = struct{}{}
	eventTypes["added_to_project"] = struct{}{}
	eventTypes["removed_from_project"] = struct{}{}
	eventTypes["moved_columns_in_project"] = struct{}{}
	eventTypes["marked_as_duplicate"] = struct{}{}
	eventTypes["unmarked_as_duplicate"] = struct{}{}
	eventTypes["converted_note_to_issue"] = struct{}{}
	// TODO: Non specified in GH API but happenning
	eventTypes["base_ref_changed"] = struct{}{}
	eventTypes["comment_deleted"] = struct{}{}
	eventTypes["deployed"] = struct{}{}
	eventTypes["transferred"] = struct{}{}
	eventTypes["head_ref_force_pushed"] = struct{}{}
	eventTypes["pinned"] = struct{}{}
	eventTypes["unpinned"] = struct{}{}
	eventTypes["ready_for_review"] = struct{}{}
	eventTypes["base_ref_force_pushed"] = struct{}{}
	eventTypes["connected"] = struct{}{}
	eventTypes["disconnected"] = struct{}{}
	eventTypes["convert_to_draft"] = struct{}{}
	eventTypes["base_ref_deleted"] = struct{}{}
	eventTypes["automatic_base_change_succeeded"] = struct{}{}
	eventTypes["automatic_base_change_failed"] = struct{}{}
	eventTypes["auto_merge_enabled"] = struct{}{}
	eventTypes["auto_merge_disabled"] = struct{}{}
	eventTypes["auto_squash_enabled"] = struct{}{}
	eventTypes["auto_squash_disabled"] = struct{}{}
	eventTypes["auto_rebase_enabled"] = struct{}{}
	eventTypes["auto_rebase_disabled"] = struct{}{}
	eventTypes["user_blocked"] = struct{}{}
	eventTypes["sync"] = struct{}{}
	eventTypes["converted_to_discussion"] = struct{}{}
	eventTypes["added_to_merge_queue"] = struct{}{}
	eventTypes["added_to_project_v2"] = struct{}{}
	eventTypes["converted_from_draft"] = struct{}{}
	eventTypes["copilot_work_finished_failure"] = struct{}{}
	eventTypes["copilot_work_finished"] = struct{}{}
	eventTypes["copilot_work_started"] = struct{}{}
	eventTypes["issue_type_added"] = struct{}{}
	eventTypes["issue_type_changed"] = struct{}{}
	eventTypes["parent_issue_added"] = struct{}{}
	eventTypes["parent_issue_removed"] = struct{}{}
	eventTypes["project_v2_item_status_changed"] = struct{}{}
	eventTypes["removed_from_merge_queue"] = struct{}{}
	eventTypes["removed_from_project_v2"] = struct{}{}
	eventTypes["sub_issue_added"] = struct{}{}
	eventTypes["sub_issue_removed"] = struct{}{}
	eventTypes["added_to_stack"] = struct{}{}
	eventTypes["archived"] = struct{}{}
	eventTypes["blocked_by_added"] = struct{}{}
	eventTypes["blocked_by_removed"] = struct{}{}
	eventTypes["blocking_added"] = struct{}{}
	eventTypes["blocking_removed"] = struct{}{}
	eventTypes["issue_comment_pinned"] = struct{}{}
	eventTypes["issue_comment_unpinned"] = struct{}{}
	eventTypes["issue_field_added"] = struct{}{}
	eventTypes["issue_field_changed"] = struct{}{}
	eventTypes["issue_field_removed"] = struct{}{}
	eventTypes["issue_type_removed"] = struct{}{}
	eventTypes["relates_to_added"] = struct{}{}
	eventTypes["relates_to_removed"] = struct{}{}
	eventTypes["removed_from_stack"] = struct{}{}
	// eventTypes[""] = struct{}{}

	// Get number of CPUs available
	thrN := lib.GetThreadsNum(ctx)
	// GitHub don't like MT quering - they say that:
	// 403 You have triggered an abuse detection mechanism. Please wait a few minutes before you try again
	// So let's get all GitHub stuff one-after-another (ugly and slow) and then spawn threads to speedup
	// Damn GitHub! - this could be working Number of CPU times faster! We're trying some hardcoded value: maxThreads
	// Seems like GitHub is not detecting abuse when using 16 threads, but it detects when using 32.
	maxThreads := 16
	if maxThreads > thrN {
		maxThreads = thrN
	}
	allowedThrN := maxThreads
	var thrMutex = &sync.Mutex{}
	ch := make(chan bool)
	nThreads := 0
	dtStart := time.Now()
	lastTime := dtStart
	checked := 0
	nRepos := len(repos)
	lib.Printf("ghapi2db.go: Processing %d repos%s - GHAPI Events part\n", nRepos, scopeSuffix(skipped))

	issues := make(map[int64]lib.IssueConfigAry)
	var issuesMutex = &sync.Mutex{}
	eids := make(map[int64][2]int64)
	eidRepos := make(map[int64][]string)
	var eidsMutex = &sync.Mutex{}
	prs := make(map[int64]github.PullRequest)
	// The pull requests that could not be read in this run: not asked for again for their next events
	prsLost := make(map[int64]struct{})
	var prsMutex = &sync.Mutex{}
	apiCalls := 0
	var apiCallsMutex = &sync.Mutex{}
	for _, orgRepo := range repos {
		go func(ch chan bool, orgRepo string) {
			if isSingleRepo && orgRepo != singleRepo {
				ch <- false
				return
			}
			ary := strings.Split(orgRepo, "/")
			if len(ary) < 2 {
				ch <- false
				return
			}
			org := ary[0]
			repo := ary[1]
			if org == "" || repo == "" {
				ch <- false
				return
			}
			gcfg := lib.IssueConfig{
				Repo: orgRepo,
			}
			// Per goroutine paging options (each goroutine advances its own Page)
			opt := &github.ListOptions{PerPage: 100}
			var (
				err      error
				events   []*github.IssueEvent
				response *github.Response
				pr       *github.PullRequest
			)
			nPages := 0
			for {
				got := false
				// tries that ended with a server, transport or unknown error
				failed := 0
				for tr := 0; tr < ctx.MaxGHAPIRetry; tr++ {
					hint, _, rem, waitPeriod := lib.GetRateLimits(gctx, ctx, gc, true)
					if ctx.GitHubDebug > 0 {
						lib.Printf("Issues Repo Events Try: %d, rem: %+v, waitPeriod: %+v, hint: %d\n", tr, rem, waitPeriod, hint)
					}
					if rem[hint] <= ctx.MinGHAPIPoints {
						if waitPeriod[hint].Seconds() <= float64(ctx.MaxGHAPIWaitSeconds) {
							if ctx.GitHubDebug > 0 {
								lib.Printf("API limit reached while getting events data, waiting %v (%d)\n", waitPeriod[hint], tr)
							}
							time.Sleep(time.Duration(1) * time.Second)
							time.Sleep(waitPeriod[hint])
							continue
						} else {
							if ctx.GHAPIErrorIsFatal {
								lib.Fatalf("API limit reached while getting issues events data, aborting, don't want to wait %v", waitPeriod[hint])
								os.Exit(1)
							} else {
								lib.Printf("Error: API limit reached while getting issues events data, aborting, don't want to wait %v\n", waitPeriod[hint])
								ch <- false
								return
							}
						}
					}
					nPages++
					if ctx.GitHubDebug > 0 {
						lib.Printf("API call for issues events %s (%d), remaining GHAPI points %+v, hint: %d\n", orgRepo, nPages, rem, hint)
					}
					apiCallsMutex.Lock()
					apiCalls++
					apiCallsMutex.Unlock()
					// Returns events in GHA format
					//events, response, err = gc.Activity.ListRepositoryEvents(gctx, org, repo, opt)
					// Returns events in Issue Event format (UI events)
					response, err = gcp.do(func(cl *github.Client) (resp *github.Response, e error) {
						events, resp, e = cl.Issues.ListRepositoryEvents(gctx, org, repo, opt)
						return
					})
					res := lib.ClassifyPossibleError(err, gcfg.String(), "Issues.ListRepositoryEvents")
					if res != "" {
						if res == lib.Abuse {
							wait := time.Duration(int(math.Pow(2.0, float64(tr+3)))) * time.Second
							thrMutex.Lock()
							if ctx.GitHubDebug > 0 {
								lib.Printf("GitHub API abuse detected (issues events), wait %v\n", wait)
							}
							if allowedThrN > 1 {
								allowedThrN--
								if ctx.GitHubDebug > 0 {
									lib.Printf("Lower threads limit (issues events): %d/%d\n", nThreads, allowedThrN)
								}
							}
							thrMutex.Unlock()
							time.Sleep(wait)
						}
						if res == lib.NotFound {
							lib.Printf("Warning: not found: %s/%s\n", org, repo)
							ch <- false
							return
						}
						if res == lib.ServerError || res == lib.APIError {
							failed++
							if !apiRetryAllowed() {
								break
							}
							apiRetryWait(ctx, tr+1)
						}
						continue
					} else {
						thrMutex.Lock()
						if allowedThrN < maxThreads {
							allowedThrN++
							if ctx.GitHubDebug > 0 {
								lib.Printf("Rise threads limit (issues events): %d/%d\n", nThreads, allowedThrN)
							}
						}
						thrMutex.Unlock()
					}
					if failed > 0 {
						lib.Printf("Recovered (Issues.ListRepositoryEvents) for %v after %d retries\n", gcfg.String(), failed)
					}
					got = true
					break
				}
				if !got {
					if ctx.GHAPIErrorIsFatal {
						lib.Fatalf("GetRateLimit call failed %d times while getting events, aborting", ctx.MaxGHAPIRetry)
						os.Exit(2)
					} else {
						lib.Printf("Error: GetRateLimit call failed %d times while getting events, aborting\n", ctx.MaxGHAPIRetry)
						if failed > 0 {
							apiFailed(orgRepo + " issue events")
						}
						ch <- false
						return
					}
				}
				minCreatedAt := time.Now()
				maxCreatedAt := recentDt
				for _, event := range events {
					createdAt := *event.CreatedAt
					if createdAt.Before(minCreatedAt) {
						minCreatedAt = createdAt
					}
					if createdAt.After(maxCreatedAt) {
						maxCreatedAt = createdAt
					}
					if isDateRange {
						if dateRangeFrom != nil && createdAt.Before(*dateRangeFrom) {
							continue
						}
						if dateRangeTo != nil && createdAt.After(*dateRangeTo) {
							continue
						}
					}
					if event.Event == nil {
						lib.Printf("Warning: Skipping event without type\n")
						continue
					}
					if event.Issue == nil {
						lib.Printf("Warning: Skipping event without issue\n")
						continue
					}
					eventType := *event.Event
					// TODO: Non specified in GH API but happenning
					// select distinct substring(msg for 56) from gha_logs where substring(msg for 28) = 'Warning: skipping event type' order by 1;
					_, ok := eventTypes[eventType]
					if !ok {
						lib.Printf("Warning: skipping event type %s for issue %s %d\n", eventType, orgRepo, *event.Issue.Number)
						continue
					}
					issue := event.Issue
					isPR := issue.IsPullRequest()
					if ctx.SkipAPIIssues && !isPR {
						continue
					}
					if ctx.SkipAPIPRs && isPR {
						continue
					}
					if isSingleIssue && (issue.Number == nil || *issue.Number != singleIssue) {
						continue
					}
					if isSingleMilestone && (issue.Milestone == nil || issue.Milestone.Title == nil || *issue.Milestone.Title != singleMilestone) {
						continue
					}
					if createdAt.Before(recentDt) {
						continue
					}
					cfg := lib.IssueConfig{Repo: issueEventRepo(c, ctx, orgRepo, createdAt)}
					eid := *event.ID
					iid := *issue.ID
					// Check for duplicate events
					eidsMutex.Lock()
					duplicate := false
					_, o := eids[eid]
					if o {
						eids[eid] = [2]int64{iid, eids[eid][1] + 1}
						eidRepos[eid] = append(eidRepos[eid], orgRepo)
						duplicate = true
					} else {
						eids[eid] = [2]int64{iid, 1}
						eidRepos[eid] = []string{orgRepo}
					}
					eidsMutex.Unlock()
					if duplicate {
						if ctx.Debug > 0 {
							lib.Printf("Note: duplicate GH event %d, %v, %v\n", eid, eids[eid], eidRepos[eid])
						}
						ch <- false
						return
					}
					if issue.Milestone != nil {
						cfg.MilestoneID = issue.Milestone.ID
					}
					if issue.Assignee != nil {
						cfg.AssigneeID = issue.Assignee.ID
					}
					if eventType == "renamed" {
						issue.Title = event.Rename.To
					}
					cfg.EventID = *event.ID
					cfg.IssueID = *issue.ID
					cfg.EventType = eventType
					cfg.CreatedAt = createdAt
					cfg.GhIssue = issue
					cfg.GhEvent = event
					cfg.Number = *issue.Number
					cfg.Pr = isPR
					// Labels
					cfg.LabelsMap = make(map[int64]string)
					for _, label := range issue.Labels {
						cfg.LabelsMap[*label.ID] = *label.Name
					}
					labelsAry := lib.Int64Ary{}
					for label := range cfg.LabelsMap {
						labelsAry = append(labelsAry, label)
					}
					sort.Sort(labelsAry)
					l := len(labelsAry)
					for i, label := range labelsAry {
						if i == l-1 {
							cfg.Labels += fmt.Sprintf("%d", label)
						} else {
							cfg.Labels += fmt.Sprintf("%d,", label)
						}
					}
					// Assignees
					cfg.AssigneesMap = make(map[int64]string)
					for _, assignee := range issue.Assignees {
						cfg.AssigneesMap[*assignee.ID] = *assignee.Login
					}
					assigneesAry := lib.Int64Ary{}
					for assignee := range cfg.AssigneesMap {
						assigneesAry = append(assigneesAry, assignee)
					}
					sort.Sort(assigneesAry)
					l = len(assigneesAry)
					for i, assignee := range assigneesAry {
						if i == l-1 {
							cfg.Assignees += fmt.Sprintf("%d", assignee)
						} else {
							cfg.Assignees += fmt.Sprintf("%d,", assignee)
						}
					}
					issuesMutex.Lock()
					_, ok = issues[cfg.IssueID]
					if ok {
						issues[cfg.IssueID] = append(issues[cfg.IssueID], cfg)
					} else {
						issues[cfg.IssueID] = []lib.IssueConfig{cfg}
					}
					issuesMutex.Unlock()
					if ctx.Debug > 1 {
						lib.Printf("Processing %v\n", cfg)
					} else if ctx.Debug == 1 {
						lib.Printf("Processing %s issue number %d, event: %s, date: %s\n", cfg.Repo, cfg.Number, cfg.EventType, lib.ToYMDHMSDate(cfg.CreatedAt))
					}
					// Handle PR
					if isPR {
						prsMutex.Lock()
						_, foundPR := prs[cfg.IssueID]
						_, lostPR := prsLost[cfg.IssueID]
						prsMutex.Unlock()
						if !foundPR && !lostPR {
							prNum := *issue.Number
							got = false
							// tries that ended with a server, transport or unknown error
							failedPR := 0
							for tr := 0; tr < ctx.MaxGHAPIRetry; tr++ {
								hint, _, rem, waitPeriod := lib.GetRateLimits(gctx, ctx, gc, true)
								if ctx.GitHubDebug > 0 {
									lib.Printf("Get PR Try: %d, rem: %+v, waitPeriod: %+v, hint: %d\n", tr, rem, waitPeriod, hint)
								}
								if rem[hint] <= ctx.MinGHAPIPoints {
									if waitPeriod[hint].Seconds() <= float64(ctx.MaxGHAPIWaitSeconds) {
										if ctx.GitHubDebug > 0 {
											lib.Printf("API limit reached while getting PR data, waiting %v (%d)\n", waitPeriod[hint], tr)
										}
										time.Sleep(time.Duration(1) * time.Second)
										time.Sleep(waitPeriod[hint])
										continue
									} else {
										if ctx.GHAPIErrorIsFatal {
											lib.Fatalf("API limit reached while getting PR data, aborting, don't want to wait %v", waitPeriod[hint])
											os.Exit(1)
										} else {
											lib.Printf("Error: API limit reached while getting PR data, aborting, don't want to wait %v\n", waitPeriod[hint])
											ch <- false
											return
										}
									}
								}
								if ctx.GitHubDebug > 0 {
									lib.Printf("API call for %s PR: %d, remaining GHAPI points %+v, hint: %d\n", orgRepo, prNum, rem, hint)
								}
								apiCallsMutex.Lock()
								apiCalls++
								apiCallsMutex.Unlock()
								_, err = gcp.do(func(cl *github.Client) (resp *github.Response, e error) {
									pr, resp, e = cl.PullRequests.Get(gctx, org, repo, prNum)
									return
								})
								// bug 69: the message names the PR (number, issue id, event) instead of the bare repository config
								res := lib.ClassifyPossibleError(err, cfg.String(), "PullRequests.Get")
								if res != "" {
									if res == lib.NotFound || res == lib.IssueIsDeleted {
										// bug 69: a deleted PR (404/410) is not a transient error: it was retried MaxGHAPIRetry times
										// and then the repository's remaining events were given up ("GetRateLimit call failed ...
										// while getting PR, aborting"). The PR is simply not synced (its issue events still are).
										pr = nil
										got = true
										break
									}
									if res == lib.Abuse {
										wait := time.Duration(int(math.Pow(2.0, float64(tr+3)))) * time.Second
										thrMutex.Lock()
										if ctx.GitHubDebug > 0 {
											lib.Printf("GitHub API abuse detected (get PR), wait %v\n", wait)
										}
										if allowedThrN > 1 {
											allowedThrN--
											if ctx.GitHubDebug > 0 {
												lib.Printf("Lower threads limit (get PR): %d/%d\n", nThreads, allowedThrN)
											}
										}
										thrMutex.Unlock()
										time.Sleep(wait)
									}
									if res == lib.ServerError || res == lib.APIError {
										failedPR++
										if !apiRetryAllowed() {
											break
										}
										apiRetryWait(ctx, tr+1)
									}
									continue
								} else {
									thrMutex.Lock()
									if allowedThrN < maxThreads {
										allowedThrN++
										if ctx.GitHubDebug > 0 {
											lib.Printf("Rise threads limit (get PR): %d/%d\n", nThreads, allowedThrN)
										}
									}
									thrMutex.Unlock()
								}
								if failedPR > 0 {
									lib.Printf("Recovered (PullRequests.Get) for %v after %d retries\n", cfg.String(), failedPR)
								}
								got = true
								break
							}
							if !got {
								if ctx.GHAPIErrorIsFatal {
									lib.Fatalf("GetRateLimit call failed %d times while getting PR, aborting", ctx.MaxGHAPIRetry)
									os.Exit(2)
								} else {
									// The pull request is not synced in this run, its issue events (and everything else
									// of the repository) still are: giving the repository up here lost all its older events
									lib.Printf("Error: getting the PR failed %d times, its events are kept: %v\n", ctx.MaxGHAPIRetry, cfg.String())
									if failedPR > 0 {
										apiFailed(fmt.Sprintf("%s pull request %d", orgRepo, prNum))
									}
									pr = nil
									prsMutex.Lock()
									prsLost[cfg.IssueID] = struct{}{}
									prsMutex.Unlock()
								}
							}
							if pr != nil {
								prsMutex.Lock()
								prs[cfg.IssueID] = *pr
								prsMutex.Unlock()
							}
						}
					}
				}
				if ctx.Debug > 0 {
					lib.Printf("%s: [%v - %v] < %v: %v\n", orgRepo, minCreatedAt, maxCreatedAt, recentDt, minCreatedAt.Before(recentDt))
				}
				if minCreatedAt.Before(recentDt) {
					break
				}
				// Handle paging
				if response.NextPage == 0 {
					break
				}
				opt.Page = response.NextPage
			}
			// Synchronize go routine
			ch <- true
		}(ch, orgRepo)
		nThreads++
		for nThreads >= allowedThrN {
			<-ch
			nThreads--
			checked++
			// Get RateLimits info
			hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gc, true)
			lib.ProgressInfo(checked, nRepos, dtStart, &lastTime, time.Duration(10)*time.Second, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
		}
	}
	// Usually all work happens on '<-ch'
	if ctx.Debug > 0 {
		lib.Printf("Final GHAPI threads join\n")
	}
	for nThreads > 0 {
		<-ch
		nThreads--
		checked++
		// Get RateLimits info
		hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gc, true)
		lib.ProgressInfo(checked, nRepos, dtStart, &lastTime, time.Duration(10)*time.Second, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
	}

	// API calls
	lib.Printf("GH Repo Events/PRs API calls: %d\n", apiCalls)

	// Do final corrections
	// manual sync: false
	lib.SyncIssuesState(gctx, gc, ctx, c, issues, prs, false)
}

func syncLicenses(ctx *lib.Ctx) {
	gctx, gcs := lib.GHClient(ctx)
	gcp := newGHClients(gctx, ctx, gcs)
	c := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(c.Close()) }()
	query := lib.RepoNamesQuery
	if !ctx.ForceAPILicenses {
		query += " and (license_key is null or license_key = '')"
	}
	repos := []string{}
	repo := ""
	rows := lib.QuerySQLWithErr(c, ctx, query)
	defer func() { lib.FatalOnError(rows.Close()) }()
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&repo))
		repos = append(repos, repo)
	}
	lib.FatalOnError(rows.Err())
	nRepos := len(repos)
	lib.Printf("Checking license on %d repos\n", nRepos)
	hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gcs, true)
	allowed := 0
	handleRate := func() (ok bool) {
		if rem[hint] <= ctx.MinGHAPIPoints {
			if wait[hint].Seconds() <= float64(ctx.MaxGHAPIWaitSeconds) {
				if ctx.GitHubDebug > 0 {
					lib.Printf("API limit reached while getting licenses data, waiting %v\n", wait[hint])
				}
				time.Sleep(time.Duration(1) * time.Second)
				time.Sleep(wait[hint])
			} else {
				if ctx.GHAPIErrorIsFatal {
					lib.Fatalf("API limit reached while getting licenses data, aborting, don't want to wait %v", wait[hint])
					os.Exit(1)
				} else {
					lib.Printf("Error: API limit reached while getting licenses data, aborting, don't want to wait %v\n", wait[hint])
					return
				}
			}
			hint, _, rem, wait = lib.GetRateLimits(gctx, ctx, gcs, true)
		}
		allowed = rem[hint] / 10
		ok = true
		return
	}
	if !handleRate() {
		return
	}
	thrN := lib.GetThreadsNum(ctx)
	processed := 0
	lastTime := time.Now()
	dtStart := lastTime
	freq := time.Duration(30) * time.Second
	mtx := &sync.Mutex{}
	found := 0
	notFound := 0
	abuses := 0
	iter := func(abused bool) (ok bool) {
		if !abused {
			processed++
			allowed--
		} else {
			allowed = 0
			abuses++
		}
		if allowed <= 0 {
			hint, _, rem, wait = lib.GetRateLimits(gctx, ctx, gcs, true)
			if !handleRate() {
				return
			}
		}
		lib.ProgressInfo(processed, nRepos, dtStart, &lastTime, freq, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
		ok = true
		return
	}
	getLicense := func(ch chan struct{}, orgRepo string) {
		defer func() {
			if ch != nil {
				ch <- struct{}{}
			}
		}()
		noLicense := func() {
			query := fmt.Sprintf(
				"update gha_repos set license_key = %s, license_name = %s, license_prob = %s, updated_at = %s where name = %s",
				lib.NValue(1),
				lib.NValue(2),
				lib.NValue(3),
				lib.NValue(4),
				lib.NValue(5),
			)
			lib.ExecSQLWithErr(c, ctx, query, "not_found", "Not found", 0.0, time.Now(), orgRepo)
			mtx.Lock()
			notFound++
			mtx.Unlock()
		}
		ary := strings.Split(orgRepo, "/")
		if len(ary) < 2 {
			lib.Printf("WARNING: malformed repo name: '%s'\n", orgRepo)
			return
		}
		org := ary[0]
		repo := ary[1]
		var license *github.RepositoryLicense
		retries := 0
		for {
			// the token is picked per request (bug 65): hint is the /rate_limit view for the budget and the logs
			var lic *github.RepositoryLicense
			resp, err := gcp.do(func(cl *github.Client) (r *github.Response, e error) {
				lic, r, e = cl.Repositories.License(gctx, org, repo)
				return
			})
			status := responseStatus(resp, err)
			if status == 0 {
				lib.Printf("License API response is null for %s/%s, skipping\n", org, repo)
				return
			}
			if status == 404 {
				lib.Printf("No license found for: %s/%s (404)\n", org, repo)
				noLicense()
				return
			}
			if status >= 400 {
				if status == 403 {
					retries++
					if retries > ctx.MaxGHAPIRetry {
						lib.Printf("Licenses abuse detected on %s/%s, giving up after %d retries\n", org, repo, ctx.MaxGHAPIRetry)
						return
					}
					lib.Printf("Licenses abuse detected on %s/%s, retrying\n", org, repo)
					mtx.Lock()
					if !iter(true) {
						mtx.Unlock()
						return
					}
					mtx.Unlock()
					continue
				} else {
					lib.Printf("No license found for: %s/%s, skipping (%d)\n", org, repo, status)
				}
				return
			}
			lib.FatalOnError(err)
			if lic == nil {
				lib.Printf("License is null for %s/%s, skipping\n", org, repo)
				return
			}
			if lic.License == nil {
				lib.Printf("No license found for: %s/%s (nil)\n", org, repo)
				return
			}
			license = lic
			break
		}
		if ctx.Debug > 0 {
			lib.Printf("%s license:%+v\n", orgRepo, license.License)
		}
		query := fmt.Sprintf(
			"update gha_repos set license_key = %s, license_name = %s, license_prob = %s, updated_at = %s where name = %s",
			lib.NValue(1),
			lib.NValue(2),
			lib.NValue(3),
			lib.NValue(4),
			lib.NValue(5),
		)
		lib.ExecSQLWithErr(c, ctx, query, license.License.Key, license.License.Name, 100.0, time.Now(), orgRepo)
		mtx.Lock()
		found++
		mtx.Unlock()
	}
	prc := 0
	if thrN > 1 {
		ch := make(chan struct{})
		nThreads := 0
		for _, repo := range repos {
			go getLicense(ch, repo)
			nThreads++
			for nThreads >= thrN {
				<-ch
				nThreads--
				prc++
				if prc%20 == 0 {
					thrN = lib.GetThreadsNum(ctx)
				}
				if !iter(false) {
					return
				}
			}
		}
		for nThreads > 0 {
			<-ch
			nThreads--
			if !iter(false) {
				return
			}
		}
	} else {
		for _, repo := range repos {
			getLicense(nil, repo)
			if !iter(false) {
				return
			}
		}
	}
	lib.Printf("Processed %d, found %d licenses, %d not found, abuses %d\n", processed, found, notFound, abuses)
}

func syncLangs(ctx *lib.Ctx) {
	gctx, gcs := lib.GHClient(ctx)
	gcp := newGHClients(gctx, ctx, gcs)
	c := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(c.Close()) }()
	query := lib.RepoNamesQuery
	if !ctx.ForceAPILangs {
		query += " and name not in (select distinct repo_name from gha_repos_langs)"
	}
	repos := []string{}
	repo := ""
	rows := lib.QuerySQLWithErr(c, ctx, query)
	defer func() { lib.FatalOnError(rows.Close()) }()
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&repo))
		repos = append(repos, repo)
	}
	lib.FatalOnError(rows.Err())
	nRepos := len(repos)
	lib.Printf("Checking programming languages on %d repos\n", nRepos)
	hint, _, rem, wait := lib.GetRateLimits(gctx, ctx, gcs, true)
	allowed := 0
	handleRate := func() (ok bool) {
		if rem[hint] <= ctx.MinGHAPIPoints {
			if wait[hint].Seconds() <= float64(ctx.MaxGHAPIWaitSeconds) {
				if ctx.GitHubDebug > 0 {
					lib.Printf("API limit reached while getting programming languages data, waiting %v\n", wait[hint])
				}
				time.Sleep(time.Duration(1) * time.Second)
				time.Sleep(wait[hint])
			} else {
				if ctx.GHAPIErrorIsFatal {
					lib.Fatalf("API limit reached while getting programming languages data, aborting, don't want to wait %v", wait[hint])
					os.Exit(1)
				} else {
					lib.Printf("Error: API limit reached while getting programming languages data, aborting, don't want to wait %v\n", wait[hint])
					return
				}
			}
			hint, _, rem, wait = lib.GetRateLimits(gctx, ctx, gcs, true)
		}
		allowed = rem[hint] / 10
		ok = true
		return
	}
	if !handleRate() {
		return
	}
	thrN := lib.GetThreadsNum(ctx)
	processed := 0
	lastTime := time.Now()
	dtStart := lastTime
	freq := time.Duration(30) * time.Second
	mtx := &sync.Mutex{}
	found := 0
	notFound := 0
	abuses := 0
	iter := func(abused bool) (ok bool) {
		if !abused {
			processed++
			allowed--
		} else {
			allowed = 0
			abuses++
		}
		if allowed <= 0 {
			hint, _, rem, wait = lib.GetRateLimits(gctx, ctx, gcs, true)
			if !handleRate() {
				return
			}
		}
		lib.ProgressInfo(processed, nRepos, dtStart, &lastTime, freq, fmt.Sprintf("API points: %+v, resets in: %+v, hint: %d", rem, wait, hint))
		ok = true
		return
	}
	getLangs := func(ch chan struct{}, orgRepo string) {
		defer func() {
			if ch != nil {
				ch <- struct{}{}
			}
		}()
		noLangs := func() {
			lib.ExecSQLWithErr(c, ctx, lib.InsertIgnore("into gha_repos_langs(repo_name, lang_name, lang_loc, lang_perc) "+lib.NValues(4)), orgRepo, "unknown", 0, 0.0)
			mtx.Lock()
			notFound++
			mtx.Unlock()
		}
		ary := strings.Split(orgRepo, "/")
		if len(ary) < 2 {
			lib.Printf("WARNING: malformed repo name: '%s'\n", orgRepo)
			return
		}
		org := ary[0]
		repo := ary[1]
		var langs map[string]int
		when := time.Now()
		retries := 0
		for {
			// the token is picked per request (bug 65): hint is the /rate_limit view for the budget and the logs
			var ls map[string]int
			resp, err := gcp.do(func(cl *github.Client) (r *github.Response, e error) {
				ls, r, e = cl.Repositories.ListLanguages(gctx, org, repo)
				return
			})
			status := responseStatus(resp, err)
			if status == 0 {
				lib.Printf("Languages API response is null for %s/%s, skipping\n", org, repo)
				return
			}
			if status == 404 {
				lib.Printf("No programming languages found for: %s/%s (404)\n", org, repo)
				noLangs()
				return
			}
			if status >= 400 {
				if status == 403 {
					retries++
					if retries > ctx.MaxGHAPIRetry {
						lib.Printf("Languages abuse detected on %s/%s, giving up after %d retries\n", org, repo, ctx.MaxGHAPIRetry)
						return
					}
					lib.Printf("Languages abuse detected on %s/%s, retrying\n", org, repo)
					mtx.Lock()
					if !iter(true) {
						mtx.Unlock()
						return
					}
					mtx.Unlock()
					continue
				} else {
					lib.Printf("No languages found for: %s/%s, skipping (%d)\n", org, repo, status)
				}
				return
			}
			lib.FatalOnError(err)
			if len(ls) == 0 {
				lib.Printf("No programming languages found for: %s/%s (0)\n", org, repo)
				noLangs()
				return
			}
			langs = ls
			break
		}
		if ctx.Debug > 0 {
			lib.Printf("%s languages: %+v\n", orgRepo, langs)
		}
		allLOC := 0
		for _, loc := range langs {
			allLOC += loc
		}
		if allLOC == 0 {
			lib.Printf("All BOC sum to 0 for: %s/%s\n", org, repo)
			noLangs()
			return
		}
		lib.ExecSQLWithErr(c, ctx, "delete from gha_repos_langs where repo_name = "+lib.NValue(1), orgRepo)
		for lang, loc := range langs {
			perc := (float64(loc) * 100.0) / float64(allLOC)
			lib.ExecSQLWithErr(c, ctx, "insert into gha_repos_langs(repo_name, lang_name, lang_loc, lang_perc, dt) "+lib.NValues(5), orgRepo, lang, loc, perc, when)
		}
		mtx.Lock()
		found++
		mtx.Unlock()
	}
	prc := 0
	if thrN > 1 {
		ch := make(chan struct{})
		nThreads := 0
		for _, repo := range repos {
			go getLangs(ch, repo)
			nThreads++
			for nThreads >= thrN {
				<-ch
				nThreads--
				prc++
				if prc%20 == 0 {
					thrN = lib.GetThreadsNum(ctx)
				}
				if !iter(false) {
					return
				}
			}
		}
		for nThreads > 0 {
			<-ch
			nThreads--
			if !iter(false) {
				return
			}
		}
	} else {
		for _, repo := range repos {
			getLangs(nil, repo)
			if !iter(false) {
				return
			}
		}
	}
	lib.Printf("Processed %d, found languages on %d repos, on %d not found, abuses: %d\n", processed, found, notFound, abuses)
}

func main() {
	// Environment context parse
	var ctx lib.Ctx
	ctx.Init()
	lib.SetupTimeoutSignal(&ctx)
	if ctx.AffiliationsDB != "" {
		gSharedAffsCtx = ctx.CopyContext()
		gSharedAffsDB = lib.PgConnDB(gSharedAffsCtx, ctx.AffiliationsDB)
		lib.SetSharedAffiliationsDB(gSharedAffsDB, gSharedAffsCtx)
		defer func() { lib.FatalOnError(gSharedAffsDB.Close()) }()
	}
	debug.SetGCPercent(25)
	// Heartbeat returning freed memory to the OS, restore passes can hold multi-GB maps.
	go func() {
		for range time.Tick(time.Minute) {
			debug.FreeOSMemory()
		}
	}()

	dtStart := time.Now()
	// Create artificial events
	if !ctx.SkipGHAPI {
		// SHA-256 git repositories have 64 character commit ids (see lib.WidenCommitIDColumns)
		con := lib.PgConn(&ctx)
		lib.WidenCommitIDColumns(con, &ctx)
		lib.FatalOnError(con.Close())
		if !ctx.SkipAPILicenses {
			syncLicenses(&ctx)
		}
		if !ctx.SkipAPILangs {
			syncLangs(&ctx)
		}
		restored := restoreStats{}
		// the events feed goes first: its native events are what the issue events, comments,
		// reviews and forks passes below check for before synthesizing artificial ones
		if !ctx.SkipAPIRepoEvents {
			restored.merge(syncRepoEvents(&ctx))
		}
		// then the issues/PRs sweep: stub pull request rows (also the ones the feed just wrote) are
		// filled and the objects still unknown to the database get their lifecycle events
		if !ctx.SkipAPIIssuesPRs {
			restored.merge(syncIssuesPRs(&ctx))
		}
		if !ctx.SkipAPIEvents {
			syncEvents(&ctx)
		}
		if !ctx.SkipAPICommits {
			syncCommits(&ctx)
		}
		if !ctx.SkipAPIComments {
			restored.merge(syncComments(&ctx))
		}
		if !ctx.SkipAPIReviews {
			restored.merge(syncReviews(&ctx))
		}
		if !ctx.SkipAPIForks {
			restored.merge(syncForks(&ctx))
		}
		if !ctx.SkipAPIReleases {
			restored.merge(syncReleases(&ctx))
		}
		if !ctx.SkipAPIStars {
			restored.merge(syncStars(&ctx))
		}
		if !ctx.SkipAPIRepoStats {
			syncRepoStats(&ctx)
		}
		if len(restored.eids) > 0 {
			lib.RunEventIDsPostprocess(&ctx, restored.eids)
		}
	}
	dtEnd := time.Now()
	lib.Printf("Time: %v\n", dtEnd.Sub(dtStart))
	// Every pass ran, but what the GitHub API calls given up after all retries were getting is missing: say so and
	// do not end with status 0
	if line, failures := apiFailuresLine(); failures > 0 {
		lib.Printf("%s\n", line)
		os.Exit(apiFailuresExitCode)
	}
}
