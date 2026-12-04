package devstatscode

import (
	"strconv"
	"time"
)

// NativeIDBandRule - one generation of GitHub event id sequences: native events created at/after Since get the band
// of their type (Bands) or DefaultBand, see NativeIDBandRules
type NativeIDBandRule struct {
	Since       time.Time
	DefaultBand int64
	Bands       map[string]int64
}

// NativeIDBandRules - native event id banding rules, newest first: the first rule whose Since <= created_at decides
// the band (see NativeIDBandBase), events older than every rule keep their raw GitHub id (band 0).
// To handle another GitHub sequence reset (or an event type moving to another sequence) PREPEND a rule with a Since a
// few days in the future (every running image must carry the rule before it activates, otherwise old and new binaries
// store the same event under two ids) and with band numbers never used by any other rule (bands must stay < 281), then
// mirror it in rust/devstatscode/src/eventid.rs (the compat tests compare both).
// 2026-09-20 rule: band 1 = the issues/PRs/comments/reviews/stars/forks/releases/... sequence, band 2 = the git
// reference sequence (PushEvent, CreateEvent, DeleteEvent).
var NativeIDBandRules = []NativeIDBandRule{
	{
		Since:       time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC),
		DefaultBand: 1,
		Bands:       map[string]int64{"PushEvent": 2, "CreateEvent": 2, "DeleteEvent": 2},
	},
}

// NativeIDBand - band of a native event given its type and creation time, 0 = raw id
func NativeIDBand(eType string, createdAt time.Time) int64 {
	for _, rule := range NativeIDBandRules {
		if createdAt.Before(rule.Since) {
			continue
		}
		if band, ok := rule.Bands[eType]; ok {
			return band
		}
		return rule.DefaultBand
	}
	return 0
}

// NativeEventID - id stored in gha_events.id (and in every *.event_id) for a native GitHub event:
// raw GitHub id + band*NativeIDBandBase; ids outside (0, NativeIDBandBase) are not GitHub sequence ids and are
// returned unchanged
func NativeEventID(rawID int64, eType string, createdAt time.Time) int64 {
	if rawID <= 0 || rawID >= NativeIDBandBase {
		return rawID
	}
	return rawID + NativeIDBand(eType, createdAt)*NativeIDBandBase
}

// NativeEventIDString - NativeEventID for the JSON string id, a non-numeric id is returned unchanged
func NativeEventIDString(rawID, eType string, createdAt time.Time) string {
	raw, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil {
		return rawID
	}
	return strconv.FormatInt(NativeEventID(raw, eType, createdAt), 10)
}

// SplitNativeEventID - (band, raw GitHub id) of a stored native event id, (0, id) for non-native ids
func SplitNativeEventID(id int64) (band, rawID int64) {
	if id <= 0 || id >= ArtificialIDBase {
		return 0, id
	}
	return id / NativeIDBandBase, id % NativeIDBandBase
}

// ArtificialTwinID - id of the artificial event the ghapi2db restore passes store for the activity that a native
// event of the given type and payload action describes. The passes restore what the archives did not deliver yet
// from the GitHub API under deterministic ids (class base + object id, see const.go). When that artificial event
// exists, a native event of the same activity that arrives later (a late archive hour, a peer database) must not be
// stored as well: the same comment, review, fork, release, opening or closing would be counted twice.
// objectID is the id of the payload object the event is about: the comment (IssueCommentEvent,
// PullRequestReviewCommentEvent, CommitCommentEvent), the review (PullRequestReviewEvent), the forkee (ForkEvent),
// the release (ReleaseEvent), the issue (IssuesEvent) or the pull request (PullRequestEvent).
// timed: the artificial `closed` event carries the object's closing time and an object can be closed more than
// once, so the native event is its twin only when both times differ by at most ArtificialTwinTolerance seconds.
// ok is false when no restore pass creates a twin for such an event (other types and actions, no object id).
func ArtificialTwinID(eType, action string, objectID int64) (twinID int64, timed, ok bool) {
	if objectID <= 0 || objectID >= SyncEventIDThreshold {
		return 0, false, false
	}
	created := action == "" || action == "created"
	switch eType {
	case "IssueCommentEvent":
		if created {
			twinID = ArtificialCommentIDBase + objectID
		}
	case "PullRequestReviewCommentEvent":
		if created {
			twinID = ArtificialReviewCommentIDBase + objectID
		}
	case "CommitCommentEvent":
		if created {
			twinID = ArtificialCommitCommentIDBase + objectID
		}
	case "PullRequestReviewEvent":
		if created {
			twinID = ArtificialReviewIDBase + objectID
		}
	case "ForkEvent":
		twinID = ArtificialForkIDBase + objectID
	case "ReleaseEvent":
		if action == "" || action == "published" {
			twinID = ArtificialReleaseIDBase + objectID
		}
	case "IssuesEvent":
		switch action {
		case "opened":
			twinID = ArtificialIssueIDBase + 2*objectID
		case "closed":
			twinID, timed = ArtificialIssueIDBase+2*objectID+1, true
		}
	case "PullRequestEvent":
		switch action {
		case "opened":
			twinID = ArtificialPRIDBase + 2*objectID
		case "closed", Merged:
			twinID, timed = ArtificialPRIDBase+2*objectID+1, true
		}
	}
	if twinID <= 0 || twinID >= SyncEventIDThreshold {
		return 0, false, false
	}
	return twinID, timed, true
}

// ArtificialTwinTimeMatch - do a native event and its timed artificial twin (see ArtificialTwinID) describe the same
// closure: their times differ by at most ArtificialTwinTolerance seconds
func ArtificialTwinTimeMatch(native, artificial time.Time) bool {
	diff := native.Sub(artificial)
	if diff < 0 {
		diff = -diff
	}
	return diff <= time.Duration(ArtificialTwinTolerance)*time.Second
}
