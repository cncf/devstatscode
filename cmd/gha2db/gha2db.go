package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math/rand"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lib "github.com/cncf/devstatscode"
	jsoniter "github.com/json-iterator/go"
	yaml "gopkg.in/yaml.v2"
)

var (
	// gGitTrailerPattern - message trailer pattern
	gGitTrailerPattern = lib.GitTrailerPattern
	// gGitAllowedTrailers - allowed commit trailer flags (lowercase/case insensitive -> correct case)
	gGitAllowedTrailers = lib.GitAllowedTrailers
)

// lineStats - counters of one GH Archive line: events found/written and, for
// damaged lines, broken chunks skipped and events recovered from the pieces
type lineStats struct {
	found     int
	events    int
	broken    int
	recovered int
}

// decodeEvent - strict decode of one JSON value in the run's format (GHA2DB_OLDFMT)
func decodeEvent(ctx *lib.Ctx, jsonStr []byte, h *lib.Event, hOld *lib.EventOld) error {
	if ctx.OldFormat {
		return jsoniter.Unmarshal(jsonStr, hOld)
	}
	return jsoniter.Unmarshal(jsonStr, h)
}

// parseJSON - process one GH Archive line. A line that is a single well-formed
// event is decoded directly; anything else (NUL padding, glued events, garbage)
// is split by lib.RecoverJSONChunks and every piece that still decodes is
// processed while the broken ones are logged and skipped - a damaged line never
// stops the run
var errBrokenChunk = errors.New("broken JSON chunk")

func parseJSON(con *sql.DB, ctx *lib.Ctx, idx, njsons int, jsonStr []byte, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, shas map[string]string) (st lineStats) {
	var (
		h    lib.Event
		hOld lib.EventOld
	)
	if lib.IsPlainLine(jsonStr) && decodeEvent(ctx, jsonStr, &h, &hOld) == nil {
		st.found, st.events = processEvent(con, ctx, jsonStr, &h, &hOld, dt, forg, frepo, orgRE, repoRE, shas)
		return
	}
	for _, chunk := range lib.RecoverJSONChunks(jsonStr) {
		h = lib.Event{}
		hOld = lib.EventOld{}
		err := decodeEvent(ctx, chunk.Bytes, &h, &hOld)
		// A broken chunk is never an event, even when the lenient decoder
		// takes it (jsoniter accepts invalid UTF-8 that Postgres rejects).
		if err == nil && chunk.Broken {
			err = errBrokenChunk
		}
		if err != nil {
			st.broken++
			logBrokenJSON(ctx, idx, njsons, chunk.Bytes, dt, err, st.broken)
			continue
		}
		st.recovered++
		f, e := processEvent(con, ctx, chunk.Bytes, &h, &hOld, dt, forg, frepo, orgRE, repoRE, shas)
		st.found += f
		st.events += e
	}
	return
}

// logBrokenJSON - log one undecodable chunk: an `Error(<hour>)` line, the chunk
// saved (best effort, only with GHA2DB_JSON) as
// jsons/error_<hour>-<line>-<lines>[-<n>].json (n > 1 for further chunks of
// the same line) and the `Cannot unmarshal` report on stdout and stderr
func logBrokenJSON(ctx *lib.Ctx, idx, njsons int, jsonStr []byte, dt time.Time, err error, nth int) {
	safeStr := lib.SafeUTF8String(string(jsonStr))
	lib.Printf("Error(%v): %v\n", lib.ToGHADate(dt), err)
	if ctx.JSONOut {
		ofn := fmt.Sprintf("jsons/error_%v-%d-%d", lib.ToGHADate(dt), idx+1, njsons)
		if nth > 1 {
			ofn = fmt.Sprintf("%s-%d", ofn, nth)
		}
		ofn += ".json"
		if werr := ioutil.WriteFile(ofn, jsonStr, 0644); werr != nil {
			lib.Printf("%v: cannot save broken JSON: %v\n", lib.ToGHADate(dt), werr)
		}
	}
	lib.Printf("%v: Cannot unmarshal:\n%s\n%v\n", dt, safeStr, err)
	fmt.Fprintf(os.Stderr, "%v: Cannot unmarshal:\n%s\n%v\n", dt, safeStr, err)
}

// processEvent - the filtering/writing half of parseJSON for one decoded event: (found, events written)
func processEvent(con *sql.DB, ctx *lib.Ctx, jsonStr []byte, h *lib.Event, hOld *lib.EventOld, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, shas map[string]string) (f int, e int) {
	var (
		fullName  string
		eid       string
		actorName string
	)
	if ctx.OldFormat {
		fullName = lib.MakeOldRepoName(&hOld.Repository)
		actorName = hOld.Actor
	} else {
		fullName = h.Repo.Name
		actorName = h.Actor.Login
	}
	if lib.RepoHit(ctx, fullName, forg, frepo, orgRE, repoRE) && lib.ActorHit(ctx, actorName) {
		if ctx.OldFormat {
			eid = fmt.Sprintf("%v", lib.HashStrings([]string{hOld.Type, hOld.Actor, hOld.Repository.Name, lib.ToYMDHMSDate(hOld.CreatedAt)}))
		} else {
			eid = h.ID
		}
		if ctx.JSONOut {
			// We want to Unmarshal/Marshall ALL JSON data, regardless of what is defined in lib.Event
			pretty := lib.PrettyPrintJSON(jsonStr)
			ofn := fmt.Sprintf("jsons/%v_%v.json", dt.Unix(), eid)
			lib.FatalOnError(ioutil.WriteFile(ofn, pretty, 0644))
		}
		if ctx.DBOut {
			if ctx.OldFormat {
				e = lib.WriteToDBOldFmt(con, ctx, eid, hOld, shas)
			} else {
				e = lib.WriteToDB(con, ctx, h, shas)
			}
		}
		if ctx.Debug >= 1 {
			lib.Printf("Processed: '%v' event: %v\n", dt, eid)
		}
		f = 1
	}
	return
}

// markAsProcessed mark maximum processed date
func markAsProcessed(con *sql.DB, ctx *lib.Ctx, dt time.Time) {
	if !ctx.DBOut {
		return
	}
	lib.ExecSQLWithErr(
		con,
		ctx,
		lib.InsertIgnore("into gha_parsed(dt) values("+lib.NValue(1)+")"),
		dt,
	)
}

// refreshCommitRoles - process/create gha_commits_roles for all commits in DB
func refreshCommitRoles(ctx *lib.Ctx) {
	// GDPR data hiding
	shaMap := lib.GetHidden(ctx, lib.HideCfgFile)
	maybeHide := lib.MaybeHideFuncTS(shaMap)
	igc := 0
	maybeGC := func(val int) {
		igc++
		if igc%val == 0 {
			runGC()
		}
	}
	// Connect to Postgres DB
	con := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(con.Close()) }()
	now := time.Now()
	offset := 0
	limit := 1000
	// Get number of CPUs available
	thrN := lib.GetThreadsNum(ctx)
	updated := 0
	grandUpdated := 0
	var mtx *sync.Mutex
	var rmtx *sync.RWMutex
	rolesMap := make(map[string]lib.AnyArray)
	addMappingFunc := func(ch chan struct{}, sha string, eventID, repoID int, repoName string, evCreatedAt time.Time, msg string) {
		if ch != nil {
			defer func() { ch <- struct{}{} }()
		}
		kyRoot := sha + "-" + strconv.Itoa(eventID) + "-"
		roleAdded := false
		msg = strings.Replace(msg, "\r", "\n", -1)
		lines := strings.Split(msg, "\n")
		for _, line := range lines {
			line := strings.TrimSpace(line)
			if line == "" {
				continue
			}
			m := lib.MatchGroups(gGitTrailerPattern, line)
			if len(m) == 0 {
				continue
			}
			oTrailer := m["name"]
			lTrailer := strings.ToLower(oTrailer)
			trailers, ok := gGitAllowedTrailers[lTrailer]
			if !ok {
				continue
			}
			fields := strings.Split(m["value"], "<")
			name := strings.TrimSpace(fields[0])
			email := ""
			if len(fields) > 1 {
				fields2 := strings.Split(fields[1], ">")
				email = strings.TrimSpace(fields2[0])
			}
			if name == "" || email == "" {
				continue
			}
			id, login := lib.LookupActorNameEmail(con, ctx, name, email, maybeHide)
			// fmt.Printf("got trailer(s) '%s': %+v -> ('%s', '%s', %d, '%s')\n", line, trailers, name, email, id, login)
			for _, role := range trailers {
				ky := kyRoot + role + "-" + strings.ToLower(email)
				if ch != nil {
					rmtx.RLock()
				}
				_, ok := rolesMap[ky]
				if ch != nil {
					rmtx.RUnlock()
				}
				if ok {
					continue
				}
				if ch != nil {
					rmtx.Lock()
				}
				rolesMap[ky] = lib.AnyArray{
					sha,
					eventID,
					role,
					id,
					maybeHide(lib.TruncToBytes(login, 120)),
					maybeHide(lib.TruncToBytes(name, 160)),
					maybeHide(lib.TruncToBytes(email, 160)),
					repoID,
					repoName,
					evCreatedAt,
				}
				if ch != nil {
					rmtx.Unlock()
				}
				roleAdded = true
			}
		}
		if roleAdded {
			if ch != nil {
				mtx.Lock()
			}
			updated++
			if ch != nil {
				mtx.Unlock()
			}
		}
	}
	firstLoop := true
	allCommits := 0
	for {
		// role, actor_id, actor_login, actor_name, actor_email, "+
		rows := lib.QuerySQLWithErr(
			con,
			ctx,
			fmt.Sprintf("select distinct sha, event_id, dup_repo_id, dup_repo_name, dup_created_at, message "+
				"from gha_commits where (sha, event_id) not in (select sha, event_id from gha_commits_roles) "+
				"order by sha, event_id limit %d offset %d",
				limit,
				offset,
			),
		)
		shas, eventIDs, repoIDs, repoNames, evCreatedAts, msgs := []string{}, []int{}, []int{}, []string{}, []time.Time{}, []string{}
		sha, eventID, repoID, repoName, evCreatedAt, msg := "", 0, 0, "", now, ""
		for rows.Next() {
			lib.FatalOnError(rows.Scan(&sha, &eventID, &repoID, &repoName, &evCreatedAt, &msg))
			shas = append(shas, sha)
			eventIDs = append(eventIDs, eventID)
			repoIDs = append(repoIDs, repoID)
			repoNames = append(repoNames, repoName)
			evCreatedAts = append(evCreatedAts, evCreatedAt)
			msgs = append(msgs, msg)
		}
		lib.FatalOnError(rows.Err())
		lib.FatalOnError(rows.Close())
		nCommits := len(shas)
		if firstLoop {
			allCommits = nCommits
		}
		if nCommits == 0 {
			break
		}
		if nCommits == limit && firstLoop {
			firstLoop = false
			arows := lib.QuerySQLWithErr(
				con,
				ctx,
				"select count(distinct sha || event_id) from gha_commits "+
					"where (sha, event_id) not in (select sha, event_id from gha_commits_roles)",
			)
			for arows.Next() {
				lib.FatalOnError(arows.Scan(&allCommits))
				break
			}
			lib.FatalOnError(arows.Err())
			lib.FatalOnError(arows.Close())
		}
		nCache := lib.EmailNameCacheLen()
		lib.Printf("Processing %d commits (all: %d) using %d CPUs, cached: %d\n", nCommits, allCommits, thrN, nCache)
		maybeGC(10)
		updated = 0
		// MT or ST
		prc := 0
		if thrN > 1 {
			ch := make(chan struct{})
			mtx = &sync.Mutex{}
			rmtx = &sync.RWMutex{}
			nThreads := 0
			for i, sha := range shas {
				eventID := eventIDs[i]
				repoID := repoIDs[i]
				repoName := repoNames[i]
				evCreatedAt := evCreatedAts[i]
				msg := msgs[i]
				go addMappingFunc(ch, sha, eventID, repoID, repoName, evCreatedAt, msg)
				nThreads++
				for nThreads >= thrN {
					_ = <-ch
					nThreads--
					prc++
					if prc%20 == 0 {
						thrN = lib.GetThreadsNum(ctx)
					}
				}
			}
			for nThreads > 0 {
				_ = <-ch
				nThreads--
			}
		} else {
			for i, sha := range shas {
				eventID := eventIDs[i]
				repoID := repoIDs[i]
				repoName := repoNames[i]
				evCreatedAt := evCreatedAts[i]
				msg := msgs[i]
				addMappingFunc(nil, sha, eventID, repoID, repoName, evCreatedAt, msg)
			}
		}
		grandUpdated += updated
		lib.Printf("Processed %d/%d commits using %d CPUs (%d so far, offset %d)\n", updated, nCommits, thrN, grandUpdated, offset)
		offset += limit
	}
	nRols := len(rolesMap)
	lib.Printf("Processed %d commits with at least 1 commit role\n", grandUpdated)
	lib.Printf("Now updating/inserting %d commit roles\n", nRols)
	updateFunc := func(ch chan struct{}, data lib.AnyArray) {
		if ch != nil {
			defer func() { ch <- struct{}{} }()
		}
		lib.ExecSQLWithErr(
			con,
			ctx,
			lib.InsertIgnore(
				"into gha_commits_roles("+
					"sha, event_id, role, actor_id, actor_login, actor_name, actor_email, "+
					"dup_repo_id, dup_repo_name, dup_created_at"+
					") "+lib.NValues(10)),
			data...,
		)
	}
	idx := 0
	if thrN > 8 {
		thrN = 8
	}
	prc := 0
	if thrN > 1 {
		ch := make(chan struct{})
		nThreads := 0
		for _, data := range rolesMap {
			idx++
			if idx%limit == 0 {
				lib.Printf("Updating/inserting commit roles: %d/%d\n", idx, nRols)
				maybeGC(20)
			}
			go updateFunc(ch, data)
			nThreads++
			for nThreads >= thrN {
				_ = <-ch
				nThreads--
				prc++
				if prc%20 == 0 {
					thrN = lib.GetThreadsNum(ctx)
				}
			}
		}
		for nThreads > 0 {
			_ = <-ch
			nThreads--
		}
	} else {
		for _, data := range rolesMap {
			idx++
			if idx%limit == 0 {
				lib.Printf("Updating/inserting commit roles: %d/%d\n", idx, nRols)
				maybeGC(20)
			}
			updateFunc(nil, data)
		}
	}
}

// updateCommitRoles - try to find missing actor IDs/Logins in gha_commits_roles table
func updateCommitRoles(ctx *lib.Ctx) {
	// GDPR data hiding
	shaMap := lib.GetHidden(ctx, lib.HideCfgFile)
	maybeHide := lib.MaybeHideFuncTS(shaMap)
	// Connect to Postgres DB
	con := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(con.Close()) }()
	rows := lib.QuerySQLWithErr(
		con,
		ctx,
		"select distinct actor_email, actor_name from gha_commits_roles where actor_id = 0 or actor_login = '' or actor_id is null or actor_login is null",
	)
	defer func() { lib.FatalOnError(rows.Close()) }()
	emails, names, email, name := []string{}, []string{}, "", ""
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&email, &name))
		emails = append(emails, email)
		names = append(names, name)
	}
	lib.FatalOnError(rows.Err())
	// Get number of CPUs available
	thrN := lib.GetThreadsNum(ctx)
	nRoles := len(emails)
	var mtx *sync.Mutex
	lib.Printf("Processing %d commit roles using %d CPUs\n", nRoles, thrN)
	updated := 0
	updateFunc := func(ch chan struct{}, name, email string) {
		if ch != nil {
			defer func() { ch <- struct{}{} }()
		}
		// fmt.Printf("Processing (%s,%s)\n", email, name)
		id, login := lib.LookupActorNameEmail(con, ctx, name, email, maybeHide)
		if id != 0 {
			// fmt.Printf("Got (%d,%s) for (%s,%s)\n", id, login, email, name)
			lib.ExecSQLWithErr(
				con,
				ctx,
				fmt.Sprintf(
					"update gha_commits_roles set actor_id=%s, actor_login=%s where actor_name=%s and actor_email=%s",
					lib.NValue(1),
					lib.NValue(2),
					lib.NValue(3),
					lib.NValue(4),
				),
				lib.AnyArray{
					id,
					maybeHide(login),
					maybeHide(name),
					maybeHide(email),
				}...,
			)
			if ch != nil {
				mtx.Lock()
			}
			updated++
			if ch != nil {
				mtx.Unlock()
			}
		}
	}
	// MT or ST
	prc := 0
	if thrN > 1 {
		ch := make(chan struct{})
		mtx = &sync.Mutex{}
		nThreads := 0
		for i, name := range names {
			email := emails[i]
			go updateFunc(ch, name, email)
			nThreads++
			for nThreads >= thrN {
				_ = <-ch
				nThreads--
				prc++
				if prc%20 == 0 {
					thrN = lib.GetThreadsNum(ctx)
				}
			}
		}
		for nThreads > 0 {
			_ = <-ch
			nThreads--
		}
	} else {
		for i, name := range names {
			email := emails[i]
			updateFunc(nil, name, email)
		}
	}
	lib.Printf("Updated %d/%d roles using %d CPUs\n", updated, nRoles, thrN)
}

// getGHAJSON - This is a work for single go routine - 1 hour of GHA data
// Usually such JSON conatin about 15000 - 60000 singe GHA events
// Boolean channel `ch` is used to synchronize go routines
func getGHAJSON(ch chan time.Time, ctx *lib.Ctx, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, shas map[string]string, skipDates map[string]struct{}) {
	lib.Printf("Working on %v\n", dt)

	// Connect to Postgres DB
	con := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(con.Close()) }()

	// Check skip GHA date config
	_, ok := skipDates[lib.ToYMDHDate(dt)]
	if ok {
		lib.Printf("Skipped %v\n", dt)
		markAsProcessed(con, ctx, dt)
		if ch != nil {
			ch <- dt
		}
		return
	}

	ghaURL := ctx.GHArchiveURL
	if ghaURL == "" {
		ghaURL = lib.GHArchiveURL
	}
	fn := fmt.Sprintf("%s%s.json.gz", ghaURL, lib.ToGHADate(dt))

	// Get gzipped JSON array via HTTP
	trials := 0
	var jsonsBytes []byte
	for {
		trials++
		if trials > 1 {
			lib.Printf("Retry(%d) %+v\n", trials, dt)
		}
		httpClient := &http.Client{Timeout: time.Minute * time.Duration(trials*ctx.HTTPTimeout)}
		response, err := httpClient.Get(fn)
		if err != nil {
			lib.Printf("%v: Error http.Get:\n%v\n", dt, err)
			if trials < ctx.HTTPRetry {
				time.Sleep(time.Duration((1+rand.Intn(20))*trials) * time.Second)
				continue
			}
			fmt.Fprintf(os.Stderr, "%v: Error http.Get:\n%v\n", dt, err)
		}
		lib.FatalOnError(err)

		// Decompress Gzipped response
		reader, err := gzip.NewReader(response.Body)
		//lib.FatalOnError(err)
		if err != nil {
			_ = response.Body.Close()
			lib.Printf("%v: No data yet, gzip reader:\n%v\n", dt, err)
			if trials < ctx.HTTPRetry {
				time.Sleep(time.Duration((1+rand.Intn(3))*trials) * time.Second)
				continue
			}
			fmt.Fprintf(os.Stderr, "%v: No data yet, gzip reader:\n%v\n", dt, err)
			if ch != nil {
				ch <- dt
			}
			lib.Printf("Gave up on %+v\n", dt)
			return
		}
		lib.Printf("Opened %s\n", fn)

		jsonsBytes, err = ioutil.ReadAll(reader)
		_ = reader.Close()
		_ = response.Body.Close()
		//lib.FatalOnError(err)
		if err != nil {
			lib.Printf("%v: Error (no data yet, ioutil readall):\n%v\n", dt, err)
			if trials < ctx.HTTPRetry {
				time.Sleep(time.Duration((1+rand.Intn(20))*trials) * time.Second)
				continue
			}
			fmt.Fprintf(os.Stderr, "%v: Error (no data yet, ioutil readall):\n%v\n", dt, err)
			if len(jsonsBytes) == 0 {
				if ch != nil {
					ch <- dt
				}
				lib.Printf("Gave up on %+v\n", dt)
				return
			}
			// The archive keeps serving a truncated/corrupted hour: use
			// whatever decompressed instead of losing the whole hour.
			lib.Printf("%v: Recovered %d bytes from broken archive after %d attempt(s), continuing\n", dt, len(jsonsBytes), trials)
		}
		if trials > 1 {
			lib.Printf("Recovered(%d) & decompressed %s\n", trials, fn)
		} else {
			lib.Printf("Decompressed %s\n", fn)
		}
		break
	}

	// Split JSON array into separate JSONs
	jsonsArray := bytes.Split(jsonsBytes, []byte("\n"))
	lib.Printf("Split %s, %d JSONs\n", fn, len(jsonsArray))

	// Process JSONs one by one
	n, f, e := 0, 0, 0
	broken, recovered := 0, 0
	njsons := len(jsonsArray)
	for i, json := range jsonsArray {
		if len(json) < 1 {
			continue
		}
		st := parseJSON(con, ctx, i, njsons, json, dt, forg, frepo, orgRE, repoRE, shas)
		n++
		f += st.found
		e += st.events
		broken += st.broken
		recovered += st.recovered
	}
	lib.Printf(
		"Parsed: %s: %d JSONs, found %d matching, events %d\n",
		fn, n, f, e,
	)
	if broken > 0 || recovered > 0 {
		lib.Printf(
			"Recovered %s: %d broken JSON chunk(s) skipped, %d event(s) recovered\n",
			fn, broken, recovered,
		)
	}
	// Mark date as computed, to skip fetching this JSON again when it contains no events for a current project
	markAsProcessed(con, ctx, dt)
	if ch != nil {
		ch <- dt
	}
}

// OpenDigger - the second event source.
// An OpenDigger hour file has the GH Archive format and holds the public GitHub events OpenDigger OBSERVED in that
// hour (GH Archive: the events created in its hour), far more of them than GH Archive delivers now. It is published
// about an hour after the hour ends, sometimes days later. After its GH Archive hours every run reads OpenDigger
// hours too and stores each event the database does not have yet: the result is the union of both archives. The
// hours processed are recorded in their own table, so a run continues where OpenDigger ingestion left off, whatever
// GH Archive hours it was asked for. Nothing here is fatal: an hour that is not published or cannot be read stays
// unrecorded and is requested again by a later run.

// odTable - the OpenDigger hours processed (what gha_parsed is for GH Archive)
const odTable = "gha_parsed_opendigger"

// odFlushEvents - events of one OpenDigger hour kept in memory before they are stored
const odFlushEvents = 5000

// outcome of one OpenDigger hour
const (
	odProcessed    = iota // read to its end and stored, the hour is recorded
	odNotAvailable        // not published: HTTP 404
	odNotFetched          // could not be read, the hour stays pending
)

// why an attempt did not read the hour
const (
	odNotPublished        = "not published"
	odRequestNotCompleted = "request not completed"
	odBrokenStream        = "broken stream"
	odTimeLimit           = "time limit reached"
)

// odStats - counters of one OpenDigger hour (summed for the whole pass)
type odStats struct {
	jsons     int // JSON lines read
	found     int // events of the project's repositories and actors
	events    int // events stored (new to the database)
	restored  int // not stored: the same activity is already there as a restored event
	old       int // not stored: created too long before the hour of the file
	broken    int // damaged chunks skipped
	recovered int // events recovered from damaged lines
}

func (st *odStats) add(o odStats) {
	st.jsons += o.jsons
	st.found += o.found
	st.events += o.events
	st.restored += o.restored
	st.old += o.old
	st.broken += o.broken
	st.recovered += o.recovered
}

// odResult - outcome of one OpenDigger hour; eids: the ids the stored events have in the database
type odResult struct {
	dt     time.Time
	status int
	st     odStats
	eids   []int64
}

// odPostprocessScripts - the targeted postprocess scripts (lib.RunEventIDsPostprocess reads them)
var odPostprocessScripts = []string{
	"util_sql/postprocess_texts_ids.sql",
	"util_sql/postprocess_labels_ids.sql",
	"util_sql/postprocess_issues_prs_ids.sql",
}

// openDiggerFirstHour - the first hour OpenDigger has
func openDiggerFirstHour() time.Time {
	first, err := time.Parse(time.RFC3339, lib.OpenDiggerFirstHour)
	lib.FatalOnError(err)
	return first.UTC()
}

// openDiggerHours - the OpenDigger hours of one run, oldest first, and how many of them precede the requested range.
// from, to: the requested hours (inclusive); first: the first hour OpenDigger has; marked: the hours already
// processed (the oldest one is where OpenDigger ingestion started on this database); lookback: hours.
//  1. catching up: the hours not processed yet between the place OpenDigger ingestion left off and the requested
//     range: every hour after the newest processed one and the gaps below it that are at most lookback hours older
//     (an hour OpenDigger never publishes is given up after that), never before the oldest processed hour;
//  2. the requested range from the first OpenDigger hour on, processed before or not, like GH Archive hours.
func openDiggerHours(from, to, first time.Time, marked []time.Time, lookback int) (hours []time.Time, nBefore int) {
	// plain UTC values, so an hour prints the same whatever it was derived from
	from, to, first = from.UTC(), to.UTC(), first.UTC()
	start := from
	if start.Before(first) {
		start = first
	}
	if to.Before(start) {
		return
	}
	if len(marked) > 0 {
		done := make(map[int64]struct{}, len(marked))
		minDt, maxDt := marked[0], marked[0]
		for _, dt := range marked {
			done[dt.Unix()] = struct{}{}
			if dt.Before(minDt) {
				minDt = dt
			}
			if dt.After(maxDt) {
				maxDt = dt
			}
		}
		low := maxDt.Add(-time.Duration(lookback) * time.Hour).UTC()
		if oldest := minDt.Add(time.Hour).UTC(); oldest.After(low) {
			low = oldest
		}
		if first.After(low) {
			low = first
		}
		for dt := low; dt.Before(start); dt = dt.Add(time.Hour) {
			if _, ok := done[dt.Unix()]; !ok {
				hours = append(hours, dt)
			}
		}
		nBefore = len(hours)
	}
	for dt := start; !dt.After(to); dt = dt.Add(time.Hour) {
		hours = append(hours, dt)
	}
	return
}

// markOpenDiggerProcessed - record the OpenDigger hour as processed
func markOpenDiggerProcessed(con *sql.DB, ctx *lib.Ctx, dt time.Time) {
	lib.ExecSQLWithErr(
		con,
		ctx,
		lib.InsertIgnore("into "+odTable+"(dt) values("+lib.NValue(1)+")"),
		dt,
	)
}

// openDiggerPlan - the hours of this run (see openDiggerHours). Creates the table of processed hours when it is
// missing and, on the first run on a database, records the hour before this run's first OpenDigger hour as the place
// where OpenDigger ingestion starts: later runs catch up from there even when none of this run's hours is published.
func openDiggerPlan(con *sql.DB, ctx *lib.Ctx, from, to, first time.Time) (hours []time.Time, nBefore int, ok bool) {
	if !lib.TableExists(con, ctx, odTable) {
		_, err := lib.ExecSQL(con, ctx, "create table if not exists "+odTable+"(dt timestamp not null, primary key(dt))")
		if err != nil && !lib.TableExists(con, ctx, odTable) {
			lib.Printf("OpenDigger: table %s cannot be created, OpenDigger is not used in this run: %v\n", odTable, err)
			return nil, 0, false
		}
	}
	rows := lib.QuerySQLWithErr(con, ctx, "select dt from "+odTable+" order by dt")
	defer func() { lib.FatalOnError(rows.Close()) }()
	marked := []time.Time{}
	var dt time.Time
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&dt))
		marked = append(marked, dt.UTC())
	}
	lib.FatalOnError(rows.Err())
	if len(marked) == 0 {
		start := from
		if start.Before(first) {
			start = first
		}
		baseline := start.Add(-time.Hour)
		markOpenDiggerProcessed(con, ctx, baseline)
		marked = append(marked, baseline)
	}
	hours, nBefore = openDiggerHours(from, to, first, marked, lib.OpenDiggerLookbackHours)
	return hours, nBefore, true
}

// restoredTwin - is the activity of this native event already stored as a restored event: the artificial event of
// a ghapi2db restore pass (lib.ArtificialTwinID) or, for a push, a push restored by get_repos that holds its head
// commit. OpenDigger delivers an event an hour to days after it happened, the restore passes may have been faster.
func restoredTwin(con *sql.DB, ctx *lib.Ctx, h *lib.Event) bool {
	pl := &h.Payload
	objectID := 0
	switch h.Type {
	case "PushEvent":
		if pl.Head == nil || *pl.Head == "" {
			return false
		}
		rows := lib.QuerySQLWithErr(con, ctx, "select 1 from gha_commits where sha = "+lib.NValue(1)+" and event_id < 0 limit 1", *pl.Head)
		defer func() { lib.FatalOnError(rows.Close()) }()
		found := rows.Next()
		lib.FatalOnError(rows.Err())
		return found
	case "IssueCommentEvent", "PullRequestReviewCommentEvent", "CommitCommentEvent":
		if pl.Comment != nil {
			objectID = pl.Comment.ID
		}
	case "PullRequestReviewEvent":
		if pl.Review != nil {
			objectID = pl.Review.ID
		}
	case "ForkEvent":
		if pl.Forkee != nil {
			objectID = pl.Forkee.ID
		}
	case "ReleaseEvent":
		if pl.Release != nil {
			objectID = pl.Release.ID
		}
	case "IssuesEvent":
		if pl.Issue != nil {
			objectID = pl.Issue.ID
		}
	case "PullRequestEvent":
		if pl.PullRequest != nil {
			objectID = pl.PullRequest.ID
		}
	default:
		return false
	}
	action := ""
	if pl.Action != nil {
		action = *pl.Action
	}
	twinID, timed, ok := lib.ArtificialTwinID(h.Type, action, int64(objectID))
	if !ok {
		return false
	}
	rows := lib.QuerySQLWithErr(con, ctx, "select created_at from gha_events where id = "+lib.NValue(1), twinID)
	defer func() { lib.FatalOnError(rows.Close()) }()
	var createdAt time.Time
	found := false
	for rows.Next() {
		lib.FatalOnError(rows.Scan(&createdAt))
		found = true
	}
	lib.FatalOnError(rows.Err())
	if !found {
		return false
	}
	return !timed || lib.ArtificialTwinTimeMatch(h.CreatedAt, createdAt)
}

// keepOpenDiggerEvent - the filtering half for one decoded OpenDigger event: an event of the project's repositories
// and actors is kept for writing unless it was created too long before the hour of its file
func keepOpenDiggerEvent(ctx *lib.Ctx, h *lib.Event, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, kept *[]lib.Event, st *odStats) {
	if !lib.RepoHit(ctx, h.Repo.Name, forg, frepo, orgRE, repoRE) || !lib.ActorHit(ctx, h.Actor.Login) {
		return
	}
	st.found++
	if h.CreatedAt.Before(dt.Add(-time.Duration(lib.OpenDiggerMaxAgeHours) * time.Hour)) {
		st.old++
		if ctx.Debug >= 1 {
			lib.Printf("OpenDigger: '%v' event: %v created %s: too old, not stored\n", dt, h.ID, lib.ToYMDHMSDate(h.CreatedAt))
		}
		return
	}
	*kept = append(*kept, *h)
}

// parseOpenDiggerJSON - one OpenDigger line: like parseJSON, but the project's events are kept, not written
func parseOpenDiggerJSON(ctx *lib.Ctx, idx int, jsonStr []byte, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, kept *[]lib.Event, st *odStats) {
	var (
		h    lib.Event
		hOld lib.EventOld
	)
	if lib.IsPlainLine(jsonStr) && decodeEvent(ctx, jsonStr, &h, &hOld) == nil {
		keepOpenDiggerEvent(ctx, &h, dt, forg, frepo, orgRE, repoRE, kept, st)
		return
	}
	broken := 0
	for _, chunk := range lib.RecoverJSONChunks(jsonStr) {
		h = lib.Event{}
		err := decodeEvent(ctx, chunk.Bytes, &h, &hOld)
		if err == nil && chunk.Broken {
			err = errBrokenChunk
		}
		if err != nil {
			broken++
			st.broken++
			logBrokenJSON(ctx, idx, 0, chunk.Bytes, dt, err, broken)
			continue
		}
		st.recovered++
		keepOpenDiggerEvent(ctx, &h, dt, forg, frepo, orgRE, repoRE, kept, st)
	}
}

// odEventLocks - one event is written by one goroutine at a time: the writer checks that an event id does not
// exist and then inserts it, so two OpenDigger hours read in parallel must not write the same event at once
// (real files do not repeat an event; the run must not stop if they ever do)
var odEventLocks [64]sync.Mutex

// odEventLock - the lock of an event id
func odEventLock(id string) *sync.Mutex {
	n, _ := strconv.ParseUint(id, 10, 64)
	return &odEventLocks[n%uint64(len(odEventLocks))]
}

// writeOpenDiggerEvents - store the kept events of an OpenDigger hour, in the order of the file: an event whose
// activity is already stored as a restored event is skipped (restoredTwin), an event id the database already has
// (GH Archive, the events feed, an earlier run) is skipped by the writer. The ids of the events stored are added
// to eids (the stored id, see lib.NativeEventID).
func writeOpenDiggerEvents(con *sql.DB, ctx *lib.Ctx, events []lib.Event, dt time.Time, shas map[string]string, st *odStats, eids *[]int64) {
	for i := range events {
		h := &events[i]
		if restoredTwin(con, ctx, h) {
			st.restored++
			if ctx.Debug >= 1 {
				lib.Printf("OpenDigger: '%v' event: %v: already restored, not stored\n", dt, h.ID)
			}
			continue
		}
		lock := odEventLock(h.ID)
		lock.Lock()
		written := lib.WriteToDB(con, ctx, h, shas)
		lock.Unlock()
		if written > 0 {
			st.events++
			if id, err := strconv.ParseInt(h.ID, 10, 64); err == nil {
				*eids = append(*eids, lib.NativeEventID(id, h.Type, h.CreatedAt))
			}
		}
		if ctx.Debug >= 1 {
			lib.Printf("Processed: '%v' event: %v\n", dt, h.ID)
		}
	}
}

// openDiggerPostprocess - the derived tables (texts, labels, issue to pull request links) of the events the pass
// stored. OpenDigger delivers events late and the regular postprocess of the structure tool links only issues and
// pull requests with ids above the ones it linked before, so the stored events get the targeted postprocess, like
// the events the ghapi2db events feed stores. Not fatal: without the scripts the pass only says so.
func openDiggerPostprocess(ctx *lib.Ctx, eids []int64) {
	if len(eids) == 0 {
		return
	}
	dataPrefix := ctx.DataDir
	if ctx.Local {
		dataPrefix = "./"
	}
	for _, script := range odPostprocessScripts {
		if _, err := lib.ReadFile(ctx, dataPrefix+script); err != nil {
			lib.Printf("OpenDigger: targeted postprocess not run for %d event(s): %s is not available\n", len(eids), script)
			return
		}
	}
	sort.Slice(eids, func(i, j int) bool { return eids[i] < eids[j] })
	lib.RunEventIDsPostprocess(ctx, eids)
}

// readOpenDiggerLine - the next line of the stream with its line end, buf is reused for lines longer than the reader's buffer
func readOpenDiggerLine(br *bufio.Reader, buf []byte) (line, nbuf []byte, err error) {
	buf = buf[:0]
	for {
		part, rerr := br.ReadSlice('\n')
		if rerr == bufio.ErrBufferFull {
			buf = append(buf, part...)
			continue
		}
		if len(buf) > 0 {
			buf = append(buf, part...)
			return buf, buf, rerr
		}
		return part, buf, rerr
	}
}

// openDiggerLimits - the time limits of an attempt at an OpenDigger hour: the answer has to start within the GH
// Archive limit of that attempt, the whole file gets lib.OpenDiggerTimeoutFactor times as long (it is hundreds of
// MB). Zero: no limit, like http.Client.Timeout.
func openDiggerLimits(ctx *lib.Ctx, trial int) (start, whole time.Duration) {
	start = time.Minute * time.Duration(trial*ctx.HTTPTimeout)
	if start < 0 {
		start = 0
	}
	return start, start * time.Duration(lib.OpenDiggerTimeoutFactor)
}

// fetchOpenDiggerHour - one attempt at an OpenDigger hour: the file is read as a stream (it is hundreds of MB, GBs
// decompressed), only the project's events are kept and they are stored (store: writeOpenDiggerEvents) when the
// stream ended cleanly (earlier only when odFlushEvents of them are waiting).
// start, whole: the time limits (openDiggerLimits) for the start of the answer and for the whole file.
// reason: "" = processed, odNotPublished, or why the attempt did not make it.
func fetchOpenDiggerHour(ctx *lib.Ctx, fn string, start, whole time.Duration, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, store func(events []lib.Event, st *odStats)) (st odStats, reason string, err error) {
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	began := time.Now()
	var timer *time.Timer
	if start > 0 {
		timer = time.AfterFunc(start, cancel)
		defer timer.Stop()
	}
	request, err := http.NewRequestWithContext(reqCtx, http.MethodGet, fn, nil)
	if err != nil {
		return st, odRequestNotCompleted, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return st, odRequestNotCompleted, err
	}
	defer func() { _ = response.Body.Close() }()
	if timer != nil {
		// the answer started in time: the file has the rest of its own limit
		timer.Reset(whole - time.Since(began))
	}
	// notRead - why the stream ended early: the time limit or the stream itself
	notRead := func() string {
		if reqCtx.Err() != nil {
			return odTimeLimit
		}
		return odBrokenStream
	}
	if response.StatusCode == http.StatusNotFound {
		return st, odNotPublished, nil
	}
	if response.StatusCode != http.StatusOK {
		return st, fmt.Sprintf("HTTP status %d", response.StatusCode), nil
	}
	reader, err := gzip.NewReader(response.Body)
	if err != nil {
		return st, notRead(), err
	}
	defer func() { _ = reader.Close() }()
	br := bufio.NewReaderSize(reader, 1<<20)
	kept := []lib.Event{}
	var (
		buf  []byte
		line []byte
		rerr error
	)
	for idx := 0; ; idx++ {
		line, buf, rerr = readOpenDiggerLine(br, buf)
		if rerr != nil && rerr != io.EOF {
			// what was kept is not stored: the next attempt (or run) reads the hour again
			return st, notRead(), rerr
		}
		if n := len(line); n > 0 && line[n-1] == '\n' {
			line = line[:n-1]
		}
		if len(line) > 0 {
			parseOpenDiggerJSON(ctx, idx, line, dt, forg, frepo, orgRE, repoRE, &kept, &st)
			st.jsons++
			if len(kept) >= odFlushEvents {
				store(kept, &st)
				kept = kept[:0]
			}
		}
		if rerr == io.EOF {
			break
		}
	}
	store(kept, &st)
	return st, "", nil
}

// getOpenDiggerJSON - one OpenDigger hour, the work of a single goroutine like getGHAJSON: fetch it (with the GH
// Archive retry settings), store the project's events the database lacks and record the hour. An hour that is not
// published or cannot be read is not recorded and never stops the run.
func getOpenDiggerJSON(ch chan odResult, ctx *lib.Ctx, dt time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, shas map[string]string) odResult {
	res := odResult{dt: dt, status: odNotFetched}

	// Connect to Postgres DB
	con := lib.PgConn(ctx)
	defer func() { lib.FatalOnError(con.Close()) }()

	odURL := ctx.OpenDiggerURL
	if odURL == "" {
		odURL = lib.OpenDiggerURL
	}
	fn := fmt.Sprintf("%s%s.json.gz", odURL, lib.ToGHADate(dt))
	// what an attempt stored before it broke stays stored: its ids count too
	store := func(events []lib.Event, st *odStats) {
		writeOpenDiggerEvents(con, ctx, events, dt, shas, st, &res.eids)
	}
	for trial := 1; ; trial++ {
		start, whole := openDiggerLimits(ctx, trial)
		st, reason, err := fetchOpenDiggerHour(ctx, fn, start, whole, dt, forg, frepo, orgRE, repoRE, store)
		if reason == "" {
			markOpenDiggerProcessed(con, ctx, dt)
			lib.Printf(
				"OpenDigger parsed: %s: %d JSONs, found %d matching, events %d, already restored %d, too old %d\n",
				fn, st.jsons, st.found, st.events, st.restored, st.old,
			)
			if st.broken > 0 || st.recovered > 0 {
				lib.Printf(
					"Recovered %s: %d broken JSON chunk(s) skipped, %d event(s) recovered\n",
					fn, st.broken, st.recovered,
				)
			}
			res.status, res.st = odProcessed, st
			break
		}
		if reason == odNotPublished {
			if ctx.Debug > 0 {
				lib.Printf("OpenDigger: %s: %s\n", fn, reason)
			}
			res.status = odNotAvailable
			break
		}
		lib.Printf("OpenDigger: %s: attempt %d of %d: %s\n", fn, trial, ctx.HTTPRetry, reason)
		if ctx.Debug > 0 && err != nil {
			lib.Printf("OpenDigger: %s: attempt %d: %v\n", fn, trial, err)
		}
		if trial >= ctx.HTTPRetry {
			lib.Printf("OpenDigger: %s: not fetched, the hour stays pending\n", fn)
			break
		}
		time.Sleep(time.Duration((1+rand.Intn(20))*trial) * time.Second)
	}
	if ch != nil {
		ch <- res
	}
	return res
}

// openDigger - the OpenDigger pass of a run, after its GH Archive hours: the hours to check (openDiggerPlan), one
// goroutine per hour like the GH Archive loop, and the summary
func openDigger(ctx *lib.Ctx, dFrom, dTo time.Time, forg, frepo map[string]struct{}, orgRE, repoRE *regexp.Regexp, shas map[string]string) {
	con := lib.PgConn(ctx)
	hours, nBefore, ok := openDiggerPlan(con, ctx, dFrom, dTo, openDiggerFirstHour())
	lib.FatalOnError(con.Close())
	if !ok || len(hours) == 0 {
		return
	}
	lib.Printf(
		"OpenDigger: %d hour(s) to check: %s - %s, %d before the requested range\n",
		len(hours), lib.ToYMDHDate(hours[0]), lib.ToYMDHDate(hours[len(hours)-1]), nBefore,
	)
	var (
		total  odStats
		counts [3]int
		eids   []int64
	)
	collect := func(res odResult) {
		counts[res.status]++
		total.add(res.st)
		eids = append(eids, res.eids...)
	}
	thrN := lib.GetThreadsNum(ctx)
	if thrN > 1 {
		ch := make(chan odResult)
		nThreads := 0
		prc := 0
		for _, dt := range hours {
			go getOpenDiggerJSON(ch, ctx, dt, forg, frepo, orgRE, repoRE, shas)
			nThreads++
			for nThreads >= thrN {
				collect(<-ch)
				nThreads--
				prc++
				if prc%10 == 0 {
					thrN = lib.GetThreadsNum(ctx)
				}
			}
		}
		for nThreads > 0 {
			collect(<-ch)
			nThreads--
		}
	} else {
		for _, dt := range hours {
			collect(getOpenDiggerJSON(nil, ctx, dt, forg, frepo, orgRE, repoRE, shas))
		}
	}
	lib.Printf(
		"OpenDigger: %d hour(s) processed, %d not available, %d not fetched; %d JSONs, found %d matching, events %d, already restored %d, too old %d\n",
		counts[odProcessed], counts[odNotAvailable], counts[odNotFetched],
		total.jsons, total.found, total.events, total.restored, total.old,
	)
	openDiggerPostprocess(ctx, eids)
}

func getMemUsage() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return fmt.Sprintf("alloc:%dM heap-alloc:%dM(%dk objs) total:%dM sys:%dM #gc:%d", m.Alloc>>20, m.HeapAlloc>>20, m.HeapObjects>>10, m.TotalAlloc>>20, m.Sys>>20, m.NumGC)
}

func runGC() {
	lib.Printf("%s", getMemUsage()+"\n")
	runtime.GC()
	lib.Printf("%s", getMemUsage()+"\n")
}

// gha2db - main work horse
func gha2db(args []string) {
	// Environment context parse
	var (
		ctx      lib.Ctx
		err      error
		hourFrom int
		hourTo   int
		dFrom    time.Time
		dTo      time.Time
	)
	// Current date
	now := time.Now()
	// Init stuff
	debug.SetGCPercent(25)
	ctx.Init()
	lib.SetupTimeoutSignal(&ctx)
	rand.Seed(time.Now().UnixNano())

	if ctx.RefreshCommitRoles {
		defer func() { refreshCommitRoles(&ctx) }()
	} else {
		defer func() { updateCommitRoles(&ctx) }()
	}

	startD, startH, endD, endH := args[0], args[1], args[2], args[3]

	// Parse from day & hour
	if strings.ToLower(startH) == lib.Now {
		hourFrom = now.Hour()
	} else {
		hourFrom, err = strconv.Atoi(startH)
		lib.FatalOnError(err)
	}

	if strings.ToLower(startD) == lib.Today {
		dFrom = lib.DayStart(now).Add(time.Duration(hourFrom) * time.Hour)
	} else {
		dFrom, err = time.Parse(
			time.RFC3339,
			fmt.Sprintf("%sT%02d:00:00+00:00", startD, hourFrom),
		)
		lib.FatalOnError(err)
	}

	// Parse to day & hour
	var currNow time.Time
	dateToFunc := func() {
		currNow = time.Now()
		if strings.ToLower(endH) == lib.Now {
			hourTo = currNow.Hour()
		} else {
			hourTo, err = strconv.Atoi(endH)
			lib.FatalOnError(err)
		}

		if strings.ToLower(endD) == lib.Today {
			dTo = lib.DayStart(currNow).Add(time.Duration(hourTo) * time.Hour)
		} else {
			dTo, err = time.Parse(
				time.RFC3339,
				fmt.Sprintf("%sT%02d:00:00+00:00", endD, hourTo),
			)
			lib.FatalOnError(err)
		}
	}
	dateToFunc()

	// Strip function to be used by MapString
	stripFunc := func(x string) string { return strings.TrimSpace(x) }

	// Stripping whitespace from org and repo params
	var (
		org   map[string]struct{}
		orgRE *regexp.Regexp
	)
	if len(args) >= 5 {
		if strings.HasPrefix(args[4], "regexp:") {
			orgRE = regexp.MustCompile(args[4][7:])
		} else {
			org = lib.StringsMapToSet(
				stripFunc,
				strings.Split(args[4], ","),
			)
		}
	}

	var (
		repo   map[string]struct{}
		repoRE *regexp.Regexp
	)
	if len(args) >= 6 {
		if strings.HasPrefix(args[5], "regexp:") {
			repoRE = regexp.MustCompile(args[5][7:])
		} else {
			repo = lib.StringsMapToSet(
				stripFunc,
				strings.Split(args[5], ","),
			)
		}
	}

	// Get number of CPUs available
	thrN := lib.GetThreadsNum(&ctx)
	lib.Printf(
		"gha2db.go: Running (%v CPUs): %v - %v %v %v\n",
		thrN, dFrom, dTo,
		strings.Join(lib.StringsSetKeys(org), "+"),
		strings.Join(lib.StringsSetKeys(repo), "+"),
	)

	// GDPR data hiding
	shaMap := lib.GetHidden(&ctx, lib.HideCfgFile)

	// Skipping JSON dates
	dataPrefix := ctx.DataDir
	if ctx.Local {
		dataPrefix = "./"
	}

	// Read GHA dates to skip
	data, err := lib.ReadFile(&ctx, dataPrefix+ctx.SkipDatesYaml)
	if err != nil {
		lib.FatalOnError(err)
		return
	}

	// Read lista nd convert it to set
	var skipDatesList lib.SkipDatesList
	lib.FatalOnError(yaml.Unmarshal(data, &skipDatesList))
	skipDates := make(map[string]struct{})
	for _, date := range skipDatesList.Dates {
		skipDates[lib.ToYMDHDate(date)] = struct{}{}
	}

	// SHA-256 git repositories have 64 character commit ids: a database created with varchar(40) commit id
	// columns gets them widened before anything is written
	if ctx.DBOut {
		con := lib.PgConn(&ctx)
		lib.WidenCommitIDColumns(con, &ctx)
		lib.FatalOnError(con.Close())
	}

	igc := 0
	maybeGC := func() {
		igc++
		if igc%24 == 0 {
			runGC()
		}
	}

	dt := dFrom
	prc := 0
	if thrN > 1 {
		ch := make(chan time.Time)
		mp := make(map[time.Time]struct{})
		nThreads := 0
		for dt.Before(dTo) || dt.Equal(dTo) {
			dateToFunc()
			go getGHAJSON(ch, &ctx, dt, org, repo, orgRE, repoRE, shaMap, skipDates)
			mp[dt] = struct{}{}
			dt = dt.Add(time.Hour)
			nThreads++
			for nThreads >= thrN {
				prcdt := <-ch
				delete(mp, prcdt)
				nThreads--
				dateToFunc()
				maybeGC()
				prc++
				if prc%10 == 0 {
					thrN = lib.GetThreadsNum(&ctx)
				}
			}
		}
		lib.Printf("Final threads join (processed %d)\n", prc)
		for nThreads > 0 {
			if ctx.Debug >= 0 {
				dta := []string{}
				for k := range mp {
					dta = append(dta, lib.ToYMDHDate(k))
				}
				lib.Printf("%d remain: %v\n", nThreads, strings.Join(dta, ", "))
			}
			prcdt := <-ch
			delete(mp, prcdt)
			nThreads--
			dateToFunc()
			maybeGC()
		}
	} else {
		lib.Printf("Using single threaded version\n")
		for dt.Before(dTo) || dt.Equal(dTo) {
			dateToFunc()
			getGHAJSON(nil, &ctx, dt, org, repo, orgRE, repoRE, shaMap, skipDates)
			dt = dt.Add(time.Hour)
			maybeGC()
		}
	}
	// OpenDigger hours: the second event source, the database gets the union of both archives (see openDigger)
	if !ctx.SkipOpenDigger && ctx.DBOut && !ctx.OldFormat {
		dateToFunc()
		if !dTo.Before(openDiggerFirstHour()) {
			openDigger(&ctx, dFrom, dTo, org, repo, orgRE, repoRE, shaMap)
			currNow = time.Now()
		}
	}
	// Finished
	lib.Printf("All done: %v\n", currNow.Sub(now))
}

func main() {
	dtStart := time.Now()
	// Required args
	if len(os.Args) < 5 {
		lib.Printf(
			"Arguments required: date_from_YYYY-MM-DD hour_from_HH date_to_YYYY-MM-DD hour_to_HH " +
				"['org1,org2,...,orgN' ['repo1,repo2,...,repoN']]\n",
		)
		os.Exit(1)
	}
	gha2db(os.Args[1:])
	dtEnd := time.Now()
	lib.Printf("Time: %v\n", dtEnd.Sub(dtStart))
}
