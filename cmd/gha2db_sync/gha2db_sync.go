package main

import (
	"database/sql"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	lib "github.com/cncf/devstatscode"
	yaml "gopkg.in/yaml.v2"
)

// metrics contain list of metrics to evaluate
type metrics struct {
	Metrics []metric `yaml:"metrics"`
}

// metric contain each metric data
// some metrics can be allowed to fail
type metric struct {
	Name                 string            `yaml:"name"`
	Periods              string            `yaml:"periods"`
	SeriesNameOrFunc     string            `yaml:"series_name_or_func"`
	MetricSQL            string            `yaml:"sql"`
	MetricSQLs           *[]string         `yaml:"sqls"`
	AddPeriodToName      bool              `yaml:"add_period_to_name"`
	Histogram            bool              `yaml:"histogram"`
	Aggregate            string            `yaml:"aggregate"`
	Skip                 string            `yaml:"skip"`
	Desc                 string            `yaml:"desc"`
	MultiValue           bool              `yaml:"multi_value"`
	EscapeValueName      bool              `yaml:"escape_value_name"`
	SkipEscapeSeriesName bool              `yaml:"skip_escape_series_name"`
	AnnotationsRanges    bool              `yaml:"annotations_ranges"`
	MergeSeries          string            `yaml:"merge_series"`
	CustomData           bool              `yaml:"custom_data"`
	CustomDataUniqueTime bool              `yaml:"custom_data_unique_time"`
	StartFrom            *time.Time        `yaml:"start_from"`
	LastHours            int               `yaml:"last_hours"`
	SeriesNameMap        map[string]string `yaml:"series_name_map"`
	EnvMap               map[string]string `yaml:"env"`
	Disabled             bool              `yaml:"disabled"`
	Drop                 string            `yaml:"drop"`
	Project              string            `yaml:"project"`
	AllowFail            bool              `yaml:"allow_fail"`
	WaitAfterFail        int               `yaml:"wait_after_fail"`
	HLL                  bool              `yaml:"hll"`
	AlwaysRecalc         bool              `yaml:"always_recalc"`
}

// String - the %+v rendering of a metric with the 'sqls' list printed as a value
// (fmt would print the address of the *[]string pointer, which is useless in logs)
func (m metric) String() string {
	sqls := "<nil>"
	if m.MetricSQLs != nil {
		sqls = fmt.Sprintf("%v", *m.MetricSQLs)
	}
	startFrom := "<nil>"
	if m.StartFrom != nil {
		startFrom = m.StartFrom.String()
	}
	return fmt.Sprintf(
		"{Name:%s Periods:%s SeriesNameOrFunc:%s MetricSQL:%s MetricSQLs:%s AddPeriodToName:%v Histogram:%v "+
			"Aggregate:%s Skip:%s Desc:%s MultiValue:%v EscapeValueName:%v SkipEscapeSeriesName:%v "+
			"AnnotationsRanges:%v MergeSeries:%s CustomData:%v CustomDataUniqueTime:%v StartFrom:%s "+
			"LastHours:%d SeriesNameMap:%v EnvMap:%v Disabled:%v Drop:%s Project:%s AllowFail:%v "+
			"WaitAfterFail:%d HLL:%v AlwaysRecalc:%v}",
		m.Name, m.Periods, m.SeriesNameOrFunc, m.MetricSQL, sqls, m.AddPeriodToName, m.Histogram,
		m.Aggregate, m.Skip, m.Desc, m.MultiValue, m.EscapeValueName, m.SkipEscapeSeriesName,
		m.AnnotationsRanges, m.MergeSeries, m.CustomData, m.CustomDataUniqueTime, startFrom,
		m.LastHours, m.SeriesNameMap, m.EnvMap, m.Disabled, m.Drop, m.Project, m.AllowFail,
		m.WaitAfterFail, m.HLL, m.AlwaysRecalc,
	)
}

// randomize - shufflues array of metrics to calculate, making sure that ctx.LastSeries is still last
func (m *metrics) randomize(ctx *lib.Ctx) {
	lib.Printf("Randomizing metrics calculation order\n")
	rand.Shuffle(len(m.Metrics), func(i, j int) { m.Metrics[i], m.Metrics[j] = m.Metrics[j], m.Metrics[i] })
	idx := -1
	lastI := len(m.Metrics) - 1
	for i, m := range m.Metrics {
		if m.SeriesNameOrFunc == ctx.LastSeries {
			idx = i
			break
		}
	}
	if idx >= 0 && idx != lastI {
		m.Metrics[idx], m.Metrics[lastI] = m.Metrics[lastI], m.Metrics[idx]
	}
}

// Add _period to all array items
func addPeriodSuffix(seriesArr []string, period string) (result []string) {
	for _, series := range seriesArr {
		result = append(result, series+"_"+period)
	}
	return
}

// Return cartesian product of all arrays starting with prefix, joined by "join" ending with suffix
func joinedCartesian(mat [][]string, prefix, join, suffix string) (result []string) {
	// rows - number of arrays to join, rowsm1 (last index of array to join)
	rows := len(mat)
	rowsm1 := rows - 1

	// lens[i] - i-th row length - 1 (last i-th row column index)
	// curr[i] - current position in i-th row, we're processing N x M x ... positions
	// All possible combinations = Cartesian
	var (
		lens []int
		curr []int
	)
	for _, row := range mat {
		lens = append(lens, len(row)-1)
		curr = append(curr, 0)
	}

	// While not for all i curr[i] == lens[i]
	for {
		// Create one of output combinations
		str := prefix
		for i := 0; i < rows; i++ {
			str += mat[i][curr[i]]
			if i < rowsm1 {
				str += join
			}
		}
		str += suffix
		result = append(result, str)

		// Stop if for all i curr[i] == lens[i]
		// Which means we processed all possible combinations
		stop := true
		for i := 0; i < rows; i++ {
			if curr[i] < lens[i] {
				stop = false
				break
			}
		}
		if stop {
			break
		}

		// increase curr[i] for some i
		for i := 0; i < rows; i++ {
			// We can move to next permutation at this i
			if curr[i] < lens[i] {
				curr[i]++
				break
			} else {
				// We have to go to another row and zero all lower positions
				for j := 0; j <= i; j++ {
					curr[j] = 0
				}
			}
		}
	}

	// Retunrs "result" containing all possible permutations
	return
}

// Parse formula in format "=prefix;suffix;join;list1item1,list1item2,...;list2item1,list2item2,...;..."
func createSeriesFromFormula(def string) (result []string) {
	ary := strings.Split(def[1:], ";")
	if len(ary) < 4 {
		lib.Fatalf(
			"series formula must have at least 4 paramaters: "+
				"prefix, suffix, join, list, %v",
			def,
		)
	}

	// prefix, join value (how to connect strings from different arrays), suffix
	prefix, suffix, join := ary[0], ary[1], ary[2]

	// Create "matrix" of strings (not a real matrix because rows can have different counts)
	var matrix [][]string
	for _, list := range ary[3:] {
		vals := strings.Split(list, ",")
		matrix = append(matrix, vals)
	}

	// Create cartesian result with all possible combinations
	result = joinedCartesian(matrix, prefix, join, suffix)
	return
}

// If env variable ends with ? then only set this value when it's not yet set or is empty
// If env variable ends with ?? then only set this value when not already defined
//
//	so if env variable is defined but empty, it will not set its value
//	while version with a single ? will
//
// If key contains @ (for example key-name@period-name) that means a key key-name should only be set for period=period-name
// If key contains ! (for example key-name!period-name) that means a key key-name should only be set for period!=period-name
// Most complex example GHA2DB_NCPUS?@d7=4 - set GHA2DB_NCPUS=4 only when calculating period d7
//
//	and that variable was not already set to non-empty value
func processEnvMap(in map[string]string, period string) (outMap map[string]string) {
	inMap := make(map[string]string)
	for k, v := range in {
		if strings.Contains(k, "@") {
			ary := strings.Split(k, "@")
			if ary[1] == period && ary[0] != "" {
				inMap[ary[0]] = v
			}
			continue
		}
		if strings.Contains(k, "!") {
			ary := strings.Split(k, "!")
			if ary[1] != period && ary[0] != "" {
				inMap[ary[0]] = v
			}
			continue
		}
		inMap[k] = v
	}
	conditional := false
	for k := range inMap {
		if strings.HasSuffix(k, "?") {
			conditional = true
			break
		}
	}
	if !conditional {
		outMap = inMap
		return
	}
	outMap = make(map[string]string)
	for k, v := range inMap {
		if strings.HasSuffix(k, "??") {
			k2 := k[0 : len(k)-2]
			_, ok := os.LookupEnv(k2)
			if !ok {
				outMap[k2] = v
			}
			continue
		}
		if strings.HasSuffix(k, "?") {
			k2 := k[0 : len(k)-1]
			val := os.Getenv(k2)
			if val == "" {
				outMap[k2] = v
			}
			continue
		}
		outMap[k] = v
	}
	return
}

// lateDataKey - 'gha_computed' marker: an hour that got new events or commits after its time series were calculated
const lateDataKey = "late_data"

// lateDataSeriesName - the default last series: its hourly points are the number of events of the hour
const lateDataSeriesName = "events_h"

// lateDataCounts - the number of events and commits every hour in [from, to) holds. ok is false when the hours
// cannot be counted (no such tables, a failed query): the time series are then calculated as before.
func lateDataCounts(con *sql.DB, ctx *lib.Ctx, from, to time.Time) (counts map[time.Time][2]int, ok bool) {
	for _, table := range []string{"gha_events", "gha_commits", "gha_computed"} {
		if !lib.TableExists(con, ctx, table) {
			return nil, false
		}
	}
	counts = make(map[time.Time][2]int)
	count := func(idx int, query string) error {
		rows, err := lib.QuerySQL(con, ctx, query, lib.ToYMDHMSDate(from), lib.ToYMDHMSDate(to))
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var (
				hour time.Time
				n    int
			)
			if err := rows.Scan(&hour, &n); err != nil {
				return err
			}
			hour = lib.HourStart(hour)
			hourCounts := counts[hour]
			hourCounts[idx] = n
			counts[hour] = hourCounts
		}
		return rows.Err()
	}
	for idx, query := range []string{
		"select date_trunc('hour', created_at), count(*) from gha_events where created_at >= " + lib.NValue(1) + " and created_at < " + lib.NValue(2) + " group by 1",
		"select date_trunc('hour', dup_created_at), count(*) from gha_commits where dup_created_at >= " + lib.NValue(1) + " and dup_created_at < " + lib.NValue(2) + " group by 1",
	} {
		if err := count(idx, query); err != nil {
			lib.Printf("Late data: error counting the hours: %v, time series are calculated as before\n", err)
			return nil, false
		}
	}
	return counts, true
}

// lateDataSeries - the points of the hourly events series (s<LastSeries>) for the hours in [from, to): the number of
// events their time series were calculated from. ok is false when there is nothing to compare with (the last
// series is not the default one, no such table, a failed query): the counts before the tools of the sync are used.
func lateDataSeries(con *sql.DB, ctx *lib.Ctx, from, to time.Time) (series map[time.Time]float64, ok bool) {
	if ctx.LastSeries != lateDataSeriesName {
		return nil, false
	}
	table := "s" + ctx.LastSeries
	if !lib.TableExists(con, ctx, table) {
		return nil, false
	}
	series = make(map[time.Time]float64)
	read := func() error {
		rows, err := lib.QuerySQL(con, ctx, "select time, value from "+table+" where time >= "+lib.NValue(1)+" and time < "+lib.NValue(2), lib.ToYMDHMSDate(from), lib.ToYMDHMSDate(to))
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var (
				hour  time.Time
				value *float64
			)
			if err := rows.Scan(&hour, &value); err != nil {
				return err
			}
			if value != nil {
				series[lib.HourStart(hour)] = *value
			}
		}
		return rows.Err()
	}
	if err := read(); err != nil {
		lib.Printf("Late data: error reading the hourly events series: %v, the hours are compared with their state before this sync\n", err)
		return nil, false
	}
	return series, true
}

// lateDataBaseline - what the time series of every hour were calculated from: the number of events is the point
// of the hourly events series where the series has the hour (so rows added by an earlier sync that failed, or
// outside a sync, are late data too), the number counted before the tools of this sync otherwise; the number of
// commits is the one counted before the tools. A point that is not a whole number of events is not used.
func lateDataBaseline(before map[time.Time][2]int, series map[time.Time]float64) map[time.Time][2]int {
	baseline := make(map[time.Time][2]int, len(before)+len(series))
	for hour, counts := range before {
		baseline[hour] = counts
	}
	for hour, value := range series {
		if !(value >= 0 && value <= 1e15) || value != math.Trunc(value) {
			continue
		}
		counts := baseline[hour]
		counts[0] = int(value)
		if counts == [2]int{} {
			delete(baseline, hour)
		} else {
			baseline[hour] = counts
		}
	}
	return baseline
}

// lateDataOldest - the hours whose number of events or commits differs between two lateDataCounts results: how
// many there are and the oldest one
func lateDataOldest(before, after map[time.Time][2]int) (oldest time.Time, hours int) {
	changed := func(hour time.Time) {
		hours++
		if oldest.IsZero() || hour.Before(oldest) {
			oldest = hour
		}
	}
	for hour, count := range after {
		if before[hour] != count {
			changed(hour)
		}
	}
	for hour := range before {
		if _, ok := after[hour]; !ok {
			changed(hour)
		}
	}
	return
}

func sync(ctx *lib.Ctx, args []string) {
	// Strip function to be used by MapString
	stripFunc := func(x string) string { return strings.TrimSpace(x) }

	// Orgs & Repos
	sOrg := ""
	if len(args) > 0 {
		sOrg = args[0]
	}
	sRepo := ""
	if len(args) > 1 {
		sRepo = args[1]
	}
	org := lib.StringsMapToArray(stripFunc, strings.Split(sOrg, ","))
	repo := lib.StringsMapToArray(stripFunc, strings.Split(sRepo, ","))
	lib.Printf("gha2db_sync.go: Running on: %s/%s\n", strings.Join(org, "+"), strings.Join(repo, "+"))

	// Local or cron mode?
	dataPrefix := ctx.DataDir
	if ctx.Local {
		dataPrefix = "./"
	}
	cmdPrefix := ""
	if ctx.LocalCmd {
		cmdPrefix = "./"
	}

	// Connect to Postgres DB
	con := lib.PgConn(ctx)
	defer func() {
		err := con.Close()
		if err != nil {
			lib.Printf("gha2db_sync.go: error closing the connection: %+v, sleeping for 300s to retry\n", err)
			time.Sleep(time.Duration(300) * time.Second)
			err = con.Close()
			if err != nil {
				lib.Printf("gha2db_sync.go: error (again) closing the connection: %+v, ignoring\n", err)
				err = nil
			}
		}
	}()

	// Get max event date from Postgres database
	var maxDtPtr *time.Time
	maxDtPg := ctx.DefaultStartDate
	if !ctx.ForceStartDate {
		lib.FatalOnError(lib.QueryRowSQL(con, ctx, "select max(dt) from gha_parsed").Scan(&maxDtPtr))
		if maxDtPtr != nil {
			maxDtPg = maxDtPtr.Add(1 * time.Hour)
		}
	}

	// Get max series date from TS database
	maxDtTSDB := ctx.DefaultStartDate
	if !ctx.ForceStartDate {
		table := "s" + ctx.LastSeries
		if lib.TableExists(con, ctx, table) {
			lib.FatalOnError(lib.QueryRowSQL(con, ctx, "select max(time) from "+table).Scan(&maxDtPtr))
			if maxDtPtr != nil {
				maxDtTSDB = *maxDtPtr
			}
		}
	}
	lib.Printf("Using start dates: pg: %s, tsdb: %s\n", lib.ToYMDHDate(maxDtPg), lib.ToYMDHDate(maxDtTSDB))

	// Create date range
	// Just to get into next GHA hour
	from := maxDtPg
	to := time.Now()
	fromDate := lib.ToYMDDate(from)
	fromHour := strconv.Itoa(from.Hour())
	toDate := lib.ToYMDDate(to)
	toHour := strconv.Itoa(to.Hour())

	// Late data: what the hours with calculated time series hold before the tools of this sync add anything
	// (the last ctx.LateDataHours of them; not when the start date is forced)
	lateOn := ctx.LateDataHours > 0 && !ctx.ForceStartDate
	lateTo := lib.HourStart(maxDtTSDB)
	lateLimit := lateTo.Add(time.Duration(-ctx.LateDataHours) * time.Hour)
	var lateBefore map[time.Time][2]int
	lateCounted := false
	if lateOn && !ctx.SkipPDB {
		lateBefore, lateCounted = lateDataCounts(con, ctx, lateLimit, lateTo)
	}

	// Get new GHAs
	if !ctx.SkipPDB {
		// Clear old DB logs
		lib.ClearDBLogs()

		// gha2db
		lib.Printf("GHA range: %s %s - %s %s\n", fromDate, fromHour, toDate, toHour)
		_, err := lib.ExecCommand(
			ctx,
			[]string{
				cmdPrefix + "gha2db",
				fromDate,
				fromHour,
				toDate,
				toHour,
				strings.Join(org, ","),
				strings.Join(repo, ","),
			},
			nil,
		)
		lib.FatalOnError(err)

		// Only run commits analysis for current DB here
		// We have updated repos to the newest state as 1st step in "devstats" call
		// We have also fetched all data from current GHA hour using "gha2db"
		// Now let's update new commits files (from newest hour)
		env := map[string]string{
			"GHA2DB_FETCH_COMMITS_MODE": "1",
			"GHA2DB_PROCESS_COMMITS":    "1",
			"GHA2DB_PROJECTS_COMMITS":   ctx.Project,
			"GHA2DB_PROJECT":            ctx.Project,
		}
		if ctx.FetchCommitsMode != 1 {
			env["GHA2DB_FETCH_COMMITS_MODE"] = strconv.Itoa(ctx.FetchCommitsMode)
		}
		if !ctx.SkipGetRepos {
			lib.Printf("Update git commits\n")
			_, err = lib.ExecCommand(
				ctx,
				[]string{
					cmdPrefix + "get_repos",
				},
				env,
			)
			lib.FatalOnError(err)
		}

		// GitHub API calls to get open issues state
		// It updates milestone and/or label(s) when different sice last comment state
		if !ctx.SkipGHAPI {
			lib.Printf("Update data from GitHub API\n")
			// Recompute views and DB summaries
			ctx.ExecFatal = false
			_, err = lib.ExecCommand(
				ctx,
				[]string{
					cmdPrefix + "ghapi2db",
				},
				nil,
			)
			ctx.ExecFatal = true
			if err != nil {
				lib.Printf("Error executing ghapi2db: %+v\n", err)
				fmt.Fprintf(os.Stderr, "Error executing ghapi2db: %+v\n", err)
			}
		}

		// Pull the events the peer database(s) (project <-> shared_db) have for our repositories and we lack
		// (before 'structure' so the copied rows get their repo groups and derived tables in this sync)
		if !ctx.SkipReconcile {
			lib.Printf("Reconcile with peer databases\n")
			ctx.ExecFatal = false
			_, err = lib.ExecCommand(
				ctx,
				[]string{
					cmdPrefix + "reconcile_dbs",
				},
				nil,
			)
			ctx.ExecFatal = true
			if err != nil {
				lib.Printf("Error executing reconcile_dbs: %+v\n", err)
				fmt.Fprintf(os.Stderr, "Error executing reconcile_dbs: %+v\n", err)
			}
		}

		// Eventual postprocess SQL's from 'structure' call
		lib.Printf("Update structure\n")
		// Recompute views and DB summaries
		_, err = lib.ExecCommand(
			ctx,
			[]string{
				cmdPrefix + "structure",
			},
			map[string]string{
				"GHA2DB_SKIPTABLE": "1",
				"GHA2DB_MGETC":     "y",
			},
		)
		lib.FatalOnError(err)

		// Late data: gha2db (a late GH Archive or OpenDigger hour), get_repos, ghapi2db and reconcile_dbs add events
		// and commits for hours whose time series are already calculated. What the hours hold now is compared with
		// what their time series were calculated from: the hourly events series, and the counts before the tools.
		// The oldest hour that differs is remembered until the time series are calculated again from it (a sync
		// that fails before that does not lose it).
		if lateCounted {
			if lateAfter, ok := lateDataCounts(con, ctx, lateLimit, lateTo); ok {
				lateSeries, _ := lateDataSeries(con, ctx, lateLimit, lateTo)
				if oldest, hours := lateDataOldest(lateDataBaseline(lateBefore, lateSeries), lateAfter); hours > 0 {
					lib.Printf("Late data: %d already calculated hour(s) changed since their time series were calculated, the oldest is %s\n", hours, lib.ToYMDHDate(oldest))
					if _, err := lib.ExecSQL(con, ctx, lib.InsertIgnore("into gha_computed(metric, dt) "+lib.NValues(2)), lateDataKey, lib.ToYMDHMSDate(oldest)); err != nil {
						lib.Printf("Late data: error remembering the hour: %v, time series are calculated as before\n", err)
					}
				}
			}
		}
	}

	// Calc metric
	ranTags := false
	if !ctx.SkipTSDB {
		metricsDir := dataPrefix + "metrics"
		if ctx.Project != "" {
			metricsDir += "/" + ctx.Project
		}
		// Regenerate points from this date
		if ctx.ResetTSDB {
			from = ctx.DefaultStartDate
		} else {
			from = maxDtTSDB
		}
		lib.Printf("TS range: %s - %s\n", lib.ToYMDHDate(from), lib.ToYMDHDate(to))
		// Late data: time series (not histograms) are calculated again from the oldest remembered hour, at most
		// ctx.LateDataHours back. Not when everything is recalculated anyway or the periods are forced.
		lateFrom := from
		lateMarked := lateOn && ctx.ComputePeriods == nil && lib.TableExists(con, ctx, "gha_computed")
		lateKeep := false
		if lateMarked && !ctx.ResetTSDB {
			var lateDt *time.Time
			err := lib.QueryRowSQL(con, ctx, "select min(dt) from gha_computed where metric = "+lib.NValue(1), lateDataKey).Scan(&lateDt)
			if err != nil {
				lib.Printf("Late data: error reading the remembered hour: %v, time series are calculated as before\n", err)
				lateKeep = true
			} else if lateDt != nil {
				dt := lib.HourStart(*lateDt)
				if dt.Before(lateLimit) {
					dt = lateLimit
				}
				if dt.Before(from) {
					lateFrom = dt
					lib.Printf("Late data: time series are calculated from %s instead of %s\n", lib.ToYMDHDate(lateFrom), lib.ToYMDHDate(from))
				}
			}
		}
		// tags/annotations/columns are recomputed once per day: on the first sync after a day boundary
		dailyRecalc := ctx.ResetTSDB || lib.DayBoundaryCrossed(ctx, from, to)

		// TSDB tags (repo groups template variable currently)
		if !ctx.SkipTags {
			if dailyRecalc {
				lib.Printf("Run tags\n")
				_, err := lib.ExecCommand(ctx, []string{cmdPrefix + "tags"}, nil)
				lib.FatalOnError(err)
				ranTags = true
				lib.Printf("Run tags finished, will also run columns later\n")
			} else {
				lib.Printf("Skipping `tags` recalculation, it is only computed once per day, on the first sync after a day boundary\n")
			}
		}
		// When resetting all TSDB data, adding new TS points will race for update TSDB structure
		// While we can just run "columns" once to ensure thay match tags output
		// Even if there are new columns after that - they will be very few not all of them to add at once
		// if ctx.ResetTSDB && !ctx.SkipColumns {
		// LG - now just run 'columns' anytime tags were run.
		if (ctx.ResetTSDB || ranTags) && !ctx.SkipColumns {
			lib.Printf("Run columns\n")
			_, err := lib.ExecCommand(ctx, []string{cmdPrefix + "columns"}, nil)
			lib.FatalOnError(err)
			lib.Printf("Run columns finished\n")
		}

		// Annotations
		if !ctx.SkipAnnotations {
			if ctx.Project != "" && (dailyRecalc || ranTags) {
				lib.Printf("Run annotations\n")
				_, err := lib.ExecCommand(
					ctx,
					[]string{
						cmdPrefix + "annotations",
					},
					nil,
				)
				lib.FatalOnError(err)
			} else {
				lib.Printf("Skipping `annotations` recalculation, it is only computed once per day, on the first sync after a day boundary, or if tags were ran during this sync\n")
			}
		}

		// Get Quick Ranges from TSDB (it is filled by annotations command)
		quickRanges := lib.GetTagValues(con, ctx, "quick_ranges", "quick_ranges_suffix")
		quickRangeStarts := lib.QuickRangeStarts(lib.GetTagValues(con, ctx, "quick_ranges", "quick_ranges_data"))
		lib.Printf("Quick ranges: %+v, compute periods: %+v\n", quickRanges, ctx.ComputePeriods)

		// Read metrics configuration
		data, err := lib.ReadFile(ctx, dataPrefix+ctx.MetricsYaml)
		if err != nil {
			lib.FatalOnError(err)
			return
		}
		var allMetrics metrics
		lib.FatalOnError(yaml.Unmarshal(data, &allMetrics))

		// randomize metrics order
		if !ctx.SkipRand {
			allMetrics.randomize(ctx)
		}

		// Keep all histograms here
		var hists [][]string
		var envMaps []map[string]string
		var allowFails []bool
		var waitAfterFails []int
		onlyMetrics := false
		if len(ctx.OnlyMetrics) > 0 {
			onlyMetrics = true
		}
		skipMetrics := false
		if len(ctx.SkipMetrics) > 0 {
			skipMetrics = true
		}

		metricsList := []metric{}
		// Iterate all metrics
		for _, metric := range allMetrics.Metrics {
			if lib.ExcludedForProject(ctx.Project, metric.Project) {
				lib.Printf("Metric %s have project setting %s which is skipped for the current %s project\n", metric.Name, metric.Project, ctx.Project)
				continue
			}
			if metric.Histogram && metric.Drop != "" {
				lib.Fatalf("you cannot use drop series property on histogram metrics: %+v", metric)
			}
			if metric.MetricSQLs != nil {
				if metric.MetricSQL != "" {
					lib.Fatalf("you cannot use both 'sql' and 'sqls' fields'")
				}
				dropAdded := false
				for _, sql := range *metric.MetricSQLs {
					newMetric := metric
					newMetric.MetricSQLs = nil
					newMetric.MetricSQL = sql
					if !dropAdded {
						dropAdded = true
					} else {
						newMetric.Drop = ""
					}
					metricsList = append(metricsList, newMetric)
				}
				continue
			}
			metricsList = append(metricsList, metric)
		}

		// Iterate all metrics
		maxWait := 0
		for _, metric := range metricsList {
			if metric.Disabled {
				continue
			}
			if onlyMetrics {
				_, ok := ctx.OnlyMetrics[metric.MetricSQL]
				if !ok {
					continue
				}
			}
			if skipMetrics {
				_, skip := ctx.SkipMetrics[metric.MetricSQL]
				if skip {
					continue
				}
			}
			dropProcessed := false
			// handle start_from (datetime) or last_hours (from now - N hours)
			fromDate := from
			if metric.StartFrom != nil && metric.LastHours > 0 {
				lib.Fatalf("you cannot use both StartFrom %v and LastHours %d", *metric.StartFrom, metric.LastHours)
			}
			if metric.StartFrom != nil && fromDate.Before(*metric.StartFrom) {
				fromDate = *metric.StartFrom
			}
			if metric.LastHours > 0 {
				dt := time.Now().Add(time.Hour * time.Duration(-metric.LastHours))
				if fromDate.Before(dt) {
					fromDate = dt
				}
			}
			if ctx.Debug > 0 && fromDate != from {
				lib.Printf("Using non-standard start date: %v, instead of %v\n", fromDate, from)
			}
			if fromDate != from && fromDate.After(to) {
				if ctx.Debug >= 0 {
					lib.Printf("Non-standard start date: %v (used instead of %v) is after end date %v, skipping\n", fromDate, from, to)
				}
				continue
			}
			// late data: a time series that starts at the newest calculated hour starts at the oldest hour that got
			// new data instead (start_from and last_hours limit that start too), and its periods are due from there
			dueFrom := from
			if !metric.Histogram && lateFrom.Before(from) && fromDate == from {
				fromDate = lateFrom
				if metric.StartFrom != nil && fromDate.Before(*metric.StartFrom) {
					fromDate = *metric.StartFrom
				}
				if metric.LastHours > 0 {
					dt := time.Now().Add(time.Hour * time.Duration(-metric.LastHours))
					if fromDate.Before(dt) {
						fromDate = dt
					}
				}
				dueFrom = fromDate
			}
			extraParams := []string{}
			if ctx.ProjectScale != 1.0 {
				extraParams = append(extraParams, fmt.Sprintf("project_scale:%f", ctx.ProjectScale))
			}
			if metric.Histogram {
				extraParams = append(extraParams, "hist")
			}
			if metric.MultiValue {
				extraParams = append(extraParams, "multivalue")
			}
			if metric.EscapeValueName {
				extraParams = append(extraParams, "escape_value_name")
			}
			if metric.SkipEscapeSeriesName {
				extraParams = append(extraParams, "skip_escape_series_name")
			}
			if metric.Desc != "" {
				extraParams = append(extraParams, "desc:"+metric.Desc)
			}
			if metric.MergeSeries != "" {
				extraParams = append(extraParams, "merge_series:"+metric.MergeSeries)
			}
			if metric.CustomData {
				extraParams = append(extraParams, "custom_data")
				if metric.CustomDataUniqueTime {
					extraParams = append(extraParams, "custom_data_unique_time")
				}
			}
			if metric.SeriesNameMap != nil {
				extraParams = append(extraParams, "series_name_map:"+fmt.Sprintf("%v", metric.SeriesNameMap))
			}
			if metric.HLL {
				extraParams = append(extraParams, "hll")
			}
			periods := strings.Split(metric.Periods, ",")
			aggregate := metric.Aggregate
			if aggregate == "" {
				aggregate = "1"
			}
			if metric.AnnotationsRanges {
				extraParams = append(extraParams, "annotations_ranges")
				periods = quickRanges
				aggregate = "1"
			}
			aggregateArr := strings.Split(aggregate, ",")
			skips := strings.Split(metric.Skip, ",")
			skipMap := make(map[string]struct{})
			for _, skip := range skips {
				skipMap[skip] = struct{}{}
			}
			if !ctx.ResetTSDB && !ctx.ResetRanges {
				extraParams = append(extraParams, "skip_past")
			}
			for _, aggrStr := range aggregateArr {
				_, err := strconv.Atoi(aggrStr)
				lib.FatalOnError(err)
				aggrSuffix := aggrStr
				if aggrSuffix == "1" {
					aggrSuffix = ""
				}
				for _, period := range periods {
					periodAggr := period + aggrSuffix
					_, found := skipMap[periodAggr]
					if found {
						if ctx.Debug > 0 {
							lib.Printf("Skipped period %s\n", periodAggr)
						}
						continue
					}
					seriesNameOrFunc := metric.SeriesNameOrFunc
					if metric.AddPeriodToName {
						seriesNameOrFunc += "_" + periodAggr
					}
					sqlFile := fmt.Sprintf("%s/%s.sql", metricsDir, metric.MetricSQL)
					var recalc bool
					// the previous period's final point is computed by the first sync after the boundary together with the current one,
					// when that sync did not succeed the recalculation starts at the previous period again (time series only)
					calcFrom := fromDate
					if metric.AlwaysRecalc {
						recalc = true
					} else {
						recalc = lib.ComputePeriodAtThisDate(ctx, period, quickRangeStarts[period], dueFrom, to, metric.Histogram)
						// Not due by the calendar rules: still recalculate when there is no 'gha_computed' marker
						// of a successful 'calc_metric' run since the current period started (crashed sync, allowed failure, ...)
						if !recalc && ctx.ComputePeriods == nil && !lib.IsPeriodComputed(con, ctx, lib.PeriodComputedKey(seriesNameOrFunc, sqlFile, periodAggr), periodAggr, quickRangeStarts[period], to) {
							lib.Printf("Period \"%s\", hist %v of metric %s was not computed successfully since the current period started, recalculating\n", periodAggr, metric.Histogram, metric.Name)
							recalc = true
							if !metric.Histogram {
								if prevStart, ok := lib.PreviousPeriodStart(ctx, periodAggr, quickRangeStarts[period], to); ok && prevStart.Before(calcFrom) {
									calcFrom = prevStart
									if metric.StartFrom != nil && calcFrom.Before(*metric.StartFrom) {
										calcFrom = *metric.StartFrom
									}
									if metric.LastHours > 0 {
										dt := time.Now().Add(time.Hour * time.Duration(-metric.LastHours))
										if calcFrom.Before(dt) {
											calcFrom = dt
										}
									}
									lib.Printf("Period \"%s\" of metric %s recalculated from %v (previous period start) instead of %v\n", periodAggr, metric.Name, lib.ToYMDHDate(calcFrom), lib.ToYMDHDate(fromDate))
								}
							}
						}
					}
					if ctx.Debug > 0 {
						lib.Printf("Recalculate period \"%s%s\", hist %v for date to %v: %v\n", period, aggrSuffix, metric.Histogram, to, recalc)
					}
					if (!ctx.ResetTSDB || ctx.ComputePeriods != nil) && !recalc {
						lib.Printf("Skipping recalculating period \"%s%s\", hist %v for date to %v, computePeriods: %+v, metric: %s\n", period, aggrSuffix, metric.Histogram, to, ctx.ComputePeriods, metric.Name)
						continue
					}
					// Histogram metrics usualy take long time, but executes single query, so there is no way to
					// Implement multi threading inside "calc_metric" call for them
					// So we're creating array of such metrics to be executed at the end - each in a separate go routine
					eParams := extraParams
					if ctx.EnableMetricsDrop && !dropProcessed {
						if metric.Drop != "" {
							eParams = append(eParams, "drop:"+metric.Drop)
						}
						dropProcessed = true
					}
					envMap := processEnvMap(metric.EnvMap, periodAggr)
					if metric.Histogram {
						lib.Printf("Scheduled histogram metric %v, period %v, desc: '%v', aggregate: '%v' ...\n", metric.Name, period, metric.Desc, aggrSuffix)
						hists = append(
							hists,
							[]string{
								cmdPrefix + "calc_metric",
								seriesNameOrFunc,
								sqlFile,
								lib.ToYMDHDate(fromDate),
								lib.ToYMDHDate(to),
								periodAggr,
								strings.Join(extraParams, ","),
							},
						)
						envMaps = append(envMaps, envMap)
						allowFails = append(allowFails, metric.AllowFail)
						waitAfterFails = append(waitAfterFails, metric.WaitAfterFail)
					} else {
						dtStart := time.Now()
						lib.Printf("Calculate metric %v, period %v, desc: '%v', aggregate: '%v' ...\n", metric.Name, period, metric.Desc, aggrSuffix)
						execCtx := ctx
						if ctx.AllowMetricFail || metric.AllowFail {
							execCtx = ctx.CopyContext()
							execCtx.ExecFatal = false
						}
						_, err = lib.ExecCommand(
							execCtx,
							[]string{
								cmdPrefix + "calc_metric",
								seriesNameOrFunc,
								sqlFile,
								lib.ToYMDHDate(calcFrom),
								lib.ToYMDHDate(to),
								periodAggr,
								strings.Join(eParams, ","),
							},
							envMap,
						)
						if !ctx.AllowMetricFail && !metric.AllowFail {
							lib.FatalOnError(err)
						} else if err != nil {
							lib.Printf("WARNING: %+v failed: %+v\n", metric, err)
							err = nil
							// late data: this time series was not calculated, the hour stays remembered
							lateKeep = true
							if metric.WaitAfterFail > 0 {
								lib.Printf("WARNING: %+v failed: waiting %d seconds\n", metric, metric.WaitAfterFail)
								time.Sleep(time.Duration(metric.WaitAfterFail) * time.Second)
								lib.Printf("WARNING: %+v failed: waited %d seconds\n", metric, metric.WaitAfterFail)
								if metric.WaitAfterFail > maxWait {
									maxWait = metric.WaitAfterFail
								}
							}
						}
						dtEnd := time.Now()
						lib.Printf("Calculated metric %v, period %v, desc: '%v', aggregate: '%v' ... %v\n", metric.Name, period, metric.Desc, aggrSuffix, dtEnd.Sub(dtStart))
					}
				}
			}
		}
		if maxWait > 0 {
			lib.Printf("There was at least one failure that requested wait (non-hist), waiting: %d seconds\n", maxWait)
			time.Sleep(time.Duration(maxWait) * time.Second)
			lib.Printf("There was at least one failure that requested wait (non-hist), waited: %d seconds\n", maxWait)
		}
		// randomize histograms
		if !ctx.SkipRand {
			lib.Printf("Randomizing histogram metrics calculation order\n")
			rand.Shuffle(
				len(hists),
				func(i, j int) {
					hists[i], hists[j] = hists[j], hists[i]
					envMaps[i], envMaps[j] = envMaps[j], envMaps[i]
					allowFails[i], allowFails[j] = allowFails[j], allowFails[i]
					waitAfterFails[i], waitAfterFails[j] = waitAfterFails[j], waitAfterFails[i]
				},
			)
		}
		// Process histograms (possibly MT)
		// Get number of CPUs available
		thrN := lib.GetThreadsNum(ctx)
		if ctx.MaxHistograms > 0 && thrN > ctx.MaxHistograms {
			lib.Printf("Number of parallel histograms limited to %d -> %d\n", thrN, ctx.MaxHistograms)
			thrN = ctx.MaxHistograms
		}
		maxRes := 0
		prc := 0
		if thrN > 1 {
			lib.Printf("Now processing %d histograms using MT%d version\n", len(hists), thrN)
			ch := make(chan int)
			nThreads := 0
			for idx, hist := range hists {
				go calcHistogram(ch, ctx, hist, envMaps[idx], allowFails[idx], waitAfterFails[idx])
				nThreads++
				for nThreads >= thrN {
					res := <-ch
					if res > maxRes {
						maxRes = res
					}
					nThreads--
					prc++
					if prc%3 == 0 {
						thrN = lib.GetThreadsNum(ctx)
						if ctx.MaxHistograms > 0 && thrN > ctx.MaxHistograms {
							thrN = ctx.MaxHistograms
						}
					}
				}
			}
			lib.Printf("Final threads join (processed %d)\n", prc)
			for nThreads > 0 {
				res := <-ch
				if res > maxRes {
					maxRes = res
				}
				nThreads--
			}
		} else {
			lib.Printf("Now processing %d histograms using ST version\n", len(hists))
			for idx, hist := range hists {
				res := calcHistogram(nil, ctx, hist, envMaps[idx], allowFails[idx], waitAfterFails[idx])
				if res > maxRes {
					maxRes = res
				}
			}
		}
		if maxRes > 0 {
			lib.Printf("There was at least one failure that requested wait (hist), waiting: %d seconds\n", maxRes)
			time.Sleep(time.Duration(maxRes) * time.Second)
			lib.Printf("There was at least one failure that requested wait (hist), waited: %d seconds\n", maxRes)
		}

		// TSDB ensure that calculated metric have all columns from tags
		if !ctx.SkipColumns {
			if ctx.RunColumns || dailyRecalc || ranTags {
				lib.Printf("Run columns\n")
				_, err := lib.ExecCommand(ctx, []string{cmdPrefix + "columns"}, nil)
				lib.FatalOnError(err)
			} else {
				lib.Printf("Skipping `columns` recalculation, it is only computed once per day, on the first sync after a day boundary, or if tags were ran during this sync\n")
			}
		}

		// Late data: all time series are calculated from the remembered hour, it is not needed any more
		if lateMarked && !lateKeep && !onlyMetrics && !skipMetrics {
			if _, err := lib.ExecSQL(con, ctx, "delete from gha_computed where metric = "+lib.NValue(1), lateDataKey); err != nil {
				lib.Printf("Late data: error clearing the remembered hour: %v, time series are calculated from it again\n", err)
			}
		}
	}

	// Vars (some tables/dashboards require vars calculation)
	if !ctx.SkipPDB && !ctx.SkipVars {
		varsFN := os.Getenv("GHA2DB_VARS_FN_YAML")
		if varsFN == "" {
			varsFN = "sync_vars.yaml"
		}
		lib.Printf("Run vars\n")
		_, err := lib.ExecCommand(
			ctx,
			[]string{cmdPrefix + "vars"},
			map[string]string{
				"GHA2DB_VARS_FN_YAML": varsFN,
			},
		)
		lib.FatalOnError(err)
	}
	lib.Printf("Sync success\n")
}

// calcHistogram - calculate single histogram by calling "calc_metric" program with parameters from "hist"
func calcHistogram(ch chan int, ctx *lib.Ctx, hist []string, envMap map[string]string, allowFail bool, waitAfterFail int) int {
	if len(hist) != 7 {
		lib.Fatalf("calcHistogram, expected 7 strings, got: %d: %v", len(hist), hist)
	}
	dtStart := time.Now()
	defer func() {
		dtEnd := time.Now()
		lib.Printf(
			"Calculated histogram %s,%s,%s,%s,%s,%s,%v,%d ... %v\n",
			hist[1],
			hist[2],
			hist[3],
			hist[4],
			hist[5],
			hist[6],
			allowFail,
			waitAfterFail,
			dtEnd.Sub(dtStart),
		)
	}()
	lib.Printf(
		"Calculate histogram %s,%s,%s,%s,%s,%s,%v,%d ...\n",
		hist[1],
		hist[2],
		hist[3],
		hist[4],
		hist[5],
		hist[6],
		allowFail,
		waitAfterFail,
	)
	chRes := 0
	execCtx := ctx
	if ctx.AllowMetricFail || allowFail {
		execCtx = ctx.CopyContext()
		execCtx.ExecFatal = false
	}
	// Execute "calc_metric"
	_, err := lib.ExecCommand(
		execCtx,
		[]string{
			hist[0],
			hist[1],
			hist[2],
			hist[3],
			hist[4],
			hist[5],
			hist[6],
		},
		envMap,
	)
	if !ctx.AllowMetricFail && !allowFail {
		lib.FatalOnError(err)
	} else if err != nil {
		lib.Printf("WARNING: histogram %+v %+v failed: %+v\n", envMap, hist, err)
		err = nil
		if waitAfterFail > 0 {
			lib.Printf("WARNING: %+v failed: waiting %d seconds\n", hist, waitAfterFail)
			time.Sleep(time.Duration(waitAfterFail) * time.Second)
			lib.Printf("WARNING: %+v failed: waited %d seconds\n", hist, waitAfterFail)
			chRes = waitAfterFail
		}
	}
	// Synchronize go routine
	if ch != nil {
		ch <- chRes
	}
	return chRes
}

// Return per project args (if no args given) or get args from command line (if given)
// When no args given and no project set (via GHA2DB_PROJECT) it panics
func getSyncArgs(ctx *lib.Ctx, osArgs []string) []string {
	// User commandline override
	if len(osArgs) > 1 {
		return osArgs[1:]
	}

	// No user commandline, get args specific to project GHA2DB_PROJECT
	if ctx.Project == "" {
		lib.Fatalf(
			"you have to set project via GHA2DB_PROJECT environment variable if you provide no commandline arguments",
		)
	}
	// Local or cron mode?
	dataPrefix := ctx.DataDir
	if ctx.Local {
		dataPrefix = "./"
	}

	// Are we running from "devstats" which already sets ENV from projects.yaml?
	envSet := os.Getenv("ENV_SET") != ""

	// Read defined projects
	data, err := lib.ReadFile(ctx, dataPrefix+ctx.ProjectsYaml)
	if err != nil {
		lib.FatalOnError(err)
		return []string{}
	}
	var projects lib.AllProjects
	lib.FatalOnError(yaml.Unmarshal(data, &projects))
	proj, ok := projects.Projects[ctx.Project]
	if ok {
		if proj.StartDate != nil && !ctx.ForceStartDate {
			ctx.DefaultStartDate = *proj.StartDate
		}
		if !envSet && proj.Env != nil {
			for envK, envV := range proj.Env {
				lib.FatalOnError(os.Setenv(envK, envV))
			}
		}
		if proj.ProjectScale != nil && *proj.ProjectScale >= 0.0 {
			ctx.ProjectScale = *proj.ProjectScale
		}
		return proj.CommandLine
	}
	// No user commandline and project not found
	lib.Fatalf(
		"project '%s' is not defined in '%s'",
		ctx.Project,
		ctx.ProjectsYaml,
	)
	return []string{}
}

func main() {
	dtStart := time.Now()
	// Environment context parse
	var ctx lib.Ctx
	ctx.Init()
	lib.SetupTimeoutSignal(&ctx)
	rand.Seed(time.Now().UnixNano())
	sync(&ctx, getSyncArgs(&ctx, os.Args))
	dtEnd := time.Now()
	lib.Printf("Time: %v\n", dtEnd.Sub(dtStart))
}
