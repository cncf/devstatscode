package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	lib "github.com/cncf/devstatscode"
	"github.com/google/go-github/v38/github"
	jsoniter "github.com/json-iterator/go"
)

// Repository events feed pass: GH Archive is built from the very same
// `GET /repos/{owner}/{repo}/events` objects, so every event the feed still
// shows (at most 300 per repository, 3 pages of 100, 90 days back) is written
// with the gha2db writer under its native id - GH Archive's own copy, when it
// arrives, is a duplicate and skipped by either side.

// feedPerPage - events per page, feedMaxPages - GitHub returns 422 for page 4
const (
	feedPerPage  = 100
	feedMaxPages = 3
)

// feedPageSizes - GitHub answers 502 (or 504) after 10 seconds when a page of a feed takes too long to build
// (release events with many assets, 2026-12): the same part of the feed is then asked for in smaller pages.
// Every size divides the one before it, so a page of a smaller size starts where a page of a bigger size does.
// The feed is the newest feedPerPage*feedMaxPages events whatever the page size (422 beyond them)
var feedPageSizes = []int{feedPerPage, 10, 1}

// feedSmallerPage - the page size to ask for when a page of perPage events cannot be served, 0 when there is none
func feedSmallerPage(perPage int) int {
	for _, size := range feedPageSizes {
		if size < perPage {
			return size
		}
	}
	return 0
}

// feedPageTooBig - GitHub gave up building the page
func feedPageTooBig(resp *github.Response) bool {
	return resp != nil && (resp.StatusCode == 502 || resp.StatusCode == 504)
}

// feedPage - one page of the repository events feed as raw JSON objects
func feedPage(gctx context.Context, gc *ghClients, org, repo string, perPage, page int) ([]json.RawMessage, *github.Response, error) {
	var events []json.RawMessage
	resp, err := gc.do(func(cl *github.Client) (*github.Response, error) {
		req, err := cl.NewRequest("GET", fmt.Sprintf("repos/%s/%s/events?per_page=%d&page=%d", org, repo, perPage, page), nil)
		if err != nil {
			return nil, err
		}
		events = nil
		return cl.Do(gctx, req, &events)
	})
	if err != nil {
		return nil, resp, err
	}
	return events, resp, nil
}

// restoreRepoEventsRepo - write the events of one repository's feed with the gha2db writer
func restoreRepoEventsRepo(gctx context.Context, gc *ghClients, c *sql.DB, ctx *lib.Ctx, filter *lib.ProjectFilter, org, repo, orgRepo string, repoID int64, shas map[string]string, stats *restoreStats) {
	name := passRepoEvents.label()
	// bug 75: gha_repos also holds repositories the project's gha2db never ingests (renamed into another
	// organization, historical scope, another project sharing the database) - their feeds are not written either.
	// A repository renamed out of the rules while a former name is inside (the heartbeat warned about it) is
	// the project's: its feed is written until the configuration covers or excludes the new name
	untracked := scopeUntracked(orgRepo)
	if !filter.RepoHit(orgRepo) && !untracked {
		stats.filteredRepos++
		if ctx.Debug > 0 {
			lib.Printf("%s: %s: outside project '%s' org/repo rules, skipping the feed\n", name, orgRepo, filter.Name)
		}
		return
	}
	// offset - the events of the feed read so far (as GitHub counts them, before it filters the pages)
	perPage := feedPerPage
	for offset := 0; offset < feedPerPage*feedMaxPages; {
		page := offset/perPage + 1
		var (
			events []json.RawMessage
			got    bool
		)
		info := fmt.Sprintf("%s: %s events page %d", name, orgRepo, page)
		if perPage != feedPerPage {
			info += fmt.Sprintf(" (%d per page)", perPage)
		}
		smaller, tooBig := feedSmallerPage(perPage), 0
		more := apiPageStop(ctx, info, func() (*github.Response, bool, error) {
			evs, resp, err := feedPage(gctx, gc, org, repo, perPage, page)
			if err != nil {
				return resp, false, err
			}
			events, got = evs, true
			return resp, resp.NextPage > 0, nil
		}, func(resp *github.Response) bool {
			if smaller == 0 || !feedPageTooBig(resp) {
				return false
			}
			tooBig = resp.StatusCode
			return true
		})
		if tooBig != 0 {
			// not tried again: the same events in smaller pages, for the rest of this feed
			lib.Printf("%s: status %d, asking for %d events per page\n", info, tooBig, smaller)
			perPage = smaller
			continue
		}
		if !got {
			return
		}
		stats.pages++
		var oldest time.Time
		for _, raw := range events {
			var ev lib.Event
			if err := jsoniter.Unmarshal(raw, &ev); err != nil {
				lib.Printf("WARNING: %s: %s: cannot unmarshal a feed event: %v, skipping the feed\n", name, orgRepo, err)
				return
			}
			if ev.Repo.ID == 0 && ev.Repo.Name == "" {
				// GitHub blanks the repository object of some events (a fork into a private
				// repository for example) - they are still this repository's events
				ev.Repo.ID, ev.Repo.Name = int(repoID), orgRepo
				if ctx.Debug > 0 {
					lib.Printf("%s: %s: %s %s has no repository object, attributed to the feed's repository\n", name, orgRepo, ev.Type, ev.ID)
				}
			}
			if int64(ev.Repo.ID) != repoID && !trackedRepo(c, ctx, orgRepo, int64(ev.Repo.ID)) {
				lib.Printf("WARNING: %s: %s: the feed belongs to %s (id %d) which is not tracked, skipping\n", name, orgRepo, ev.Repo.Name, ev.Repo.ID)
				return
			}
			stats.checked++
			if oldest.IsZero() || ev.CreatedAt.Before(oldest) {
				oldest = ev.CreatedAt
			}
			// the same actor filters gha2db applies to the archives
			if !lib.ActorHit(ctx, ev.Actor.Login) {
				continue
			}
			// the feed carries the repository's current name on every event, also on those older than a rename:
			// the event gets the name (and organization) of its time, like its GH Archive copy has
			var evOrgID interface{}
			if ev.Org != nil {
				evOrgID = int64(ev.Org.ID)
			}
			atName, atOrgID, renamed := lib.RepoNameAt(c, ctx, int64(ev.Repo.ID), ev.Repo.Name, evOrgID, ev.CreatedAt)
			if renamed {
				ev.Repo.Name = atName
				ev.Org = nil
				if atOrgID != nil {
					ev.Org = &lib.Org{ID: int(atOrgID.(int64)), Login: repoOwner(atName)}
				}
			}
			// and the project's org/repo/actor rules (bug 75). An event of the feed's own repository also passes
			// the org/repo rules under a name taken from the archived events (the project ingested that name then)
			// and when the repository was renamed out of the rules - unless the name is explicitly excluded
			repoHit := filter.RepoHit(ev.Repo.Name) ||
				((renamed || untracked) && int64(ev.Repo.ID) == repoID && !filter.RepoExcluded(ev.Repo.Name))
			if !repoHit || !filter.ActorHit(ev.Actor.Login) {
				stats.filteredEvents++
				if ctx.Debug > 0 {
					lib.Printf("%s: %s: %s %s by %s is outside project '%s' org/repo/actor rules, skipping\n", name, orgRepo, ev.Type, ev.ID, ev.Actor.Login, filter.Name)
				}
				continue
			}
			if lib.WriteToDB(c, ctx, &ev, shas) == 0 {
				continue
			}
			stats.restored++
			stats.addType(ev.Type)
			stats.mark(ev.CreatedAt)
			if eid, err := strconv.ParseInt(ev.ID, 10, 64); err == nil {
				// the stored (banded) id, see lib.NativeEventID - the targeted postprocess selects by it
				stats.eids = append(stats.eids, lib.NativeEventID(eid, ev.Type, ev.CreatedAt))
			}
			if ctx.Debug > 0 {
				lib.Printf("%s: %s: restored %s %s (%v)\n", name, orgRepo, ev.Type, ev.ID, ev.CreatedAt)
			}
		}
		if ctx.Debug > 0 {
			lib.Printf("%s: %s: page %d: %d events, oldest %v, restored so far %d\n", name, orgRepo, page, len(events), oldest, stats.restored)
		}
		// only the `Link: next` header decides: GitHub filters the feed after paginating it
		// (a "full" page holds 84-96 events while more pages follow) and orders it by id,
		// which is no longer monotonic in time, so neither a short page nor an old event
		// on the page means the remaining pages are old
		if !more {
			return
		}
		offset += perPage
	}
}

// syncRepoEvents - repository events feed pass
func syncRepoEvents(ctx *lib.Ctx) restoreStats {
	shas := lib.GetHidden(ctx, lib.HideCfgFile)
	name := passRepoEvents.label()
	// the feed writes native events with the gha2db writer, so it accepts exactly what the project's own
	// gha2db accepts from the archives: its projects.yaml `command_line` org/repo rules and actor filters
	// (bug 75) - no rules when there is no projects.yaml or no enabled project uses this database
	filter := &getProjectRules(ctx).filter
	if filter.Active() || ctx.Debug > 0 {
		lib.Printf("%s: filter: %s\n", name, filter.Info())
	}
	stats := restorePass(ctx, passRepoEvents, func(gctx context.Context, gc *ghClients, c *sql.DB, ctx *lib.Ctx, org, repo, orgRepo string, repoID int64, orgID interface{}, recentDt time.Time, maybeHide func(string) string, stats *restoreStats) {
		restoreRepoEventsRepo(gctx, gc, c, ctx, filter, org, repo, orgRepo, repoID, shas, stats)
	})
	if filter.Active() {
		lib.Printf("%s: filtered out %d repo(s) and %d event(s) outside project '%s' org/repo/actor rules\n", name, stats.filteredRepos, stats.filteredEvents, filter.Name)
	}
	return stats
}
