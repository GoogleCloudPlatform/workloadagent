/*
Copyright 2024 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package oraclemetrics queries Oracle database and sends the results as metrics to Cloud Monitoring.
package oraclemetrics

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/monitoring/apiv3/v2"
	"github.com/googleapis/gax-go/v2"
	"github.com/sijms/go-ora"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"golang.org/x/exp/maps"
	"github.com/gammazero/workerpool"
	"github.com/GoogleCloudPlatform/workloadagent/internal/usagemetrics"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/cloudmonitoring"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce/metadataserver"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/log"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/recovery"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/secret"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/timeseries"

	mpb "google.golang.org/genproto/googleapis/api/metric"
	mrespb "google.golang.org/genproto/googleapis/api/monitoredres"
	cpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	monitoringpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	mrpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	tspb "google.golang.org/protobuf/types/known/timestamppb"
	configpb "github.com/GoogleCloudPlatform/workloadagent/protos/configuration"
)

const (
	metricURL   = "workload.googleapis.com/oracle"
	dbViewQuery = `SELECT d.dbid, d.db_unique_name, d.database_role, p.name AS pdb_name FROM v$database d LEFT JOIN v$pdbs p ON 1=1`
	healthQuery = `SELECT 1 FROM dual`
	// startupQueryTimeout bounds each database call made while creating the collector, so that a
	// stalled database can't hang New.
	startupQueryTimeout = 10 * time.Second
	// maxReportedQueryFailures is the number of consecutive non-auth failures of a query that are
	// logged at error level and reported to usage metrics. Further consecutive failures (e.g. a
	// persistent ORA-00942 / ORA-01031 from a missing grant) are logged at debug level until the
	// query succeeds, while the query keeps being retried every collection interval.
	maxReportedQueryFailures = 3
	// authRetryInterval is how often a service disabled by a retryable authentication error is
	// retried.
	authRetryInterval = time.Hour
	// Conservative gRPC keepalive parameters for Cloud Monitoring so half-open sockets are
	// detected and recycled even without a prior GOAWAY, while staying within GFE ping limits.
	monitoringKeepaliveTime    = time.Minute
	monitoringKeepaliveTimeout = 20 * time.Second
)

var (
	// sendTimeSeriesTimeout bounds sending metrics to Cloud Monitoring, including retries.
	sendTimeSeriesTimeout = 30 * time.Second
	// createTimeSeriesTimeout bounds each CreateTimeSeries RPC attempt so a stalled attempt fails
	// fast enough for CreateTimeSeriesWithRetry to retry within sendTimeSeriesTimeout.
	createTimeSeriesTimeout = 10 * time.Second
	// Patterns for Oracle error codes related to authentication and session logon privileges. Word
	// boundaries prevent matching longer codes (e.g. ORA-10456 contains "ORA-1045"), and matching is
	// case-insensitive because go_ora formats some errors as "ora-%d".
	//
	// permanentAuthErrorPattern matches errors that disable the service until the agent is
	// restarted, because they may count toward FAILED_LOGIN_ATTEMPTS or require changing the agent's
	// credentials.
	//   ORA-01005: null password given; logon denied
	//   ORA-01017: invalid username/password; logon denied
	//   ORA-28001: the password has expired
	//   ORA-28041: authentication protocol internal error
	permanentAuthErrorPattern = regexp.MustCompile(`(?i)\bORA-0?(1005|1017|28001|28041)\b`)
	// retryableAuthErrorPattern matches errors that don't count toward FAILED_LOGIN_ATTEMPTS and can
	// be fixed on the database side without changing the agent's credentials (e.g. the DEFAULT
	// profile unlocks accounts after 1 day). The service is retried every authRetryInterval.
	//   ORA-01045: user lacks CREATE SESSION privilege; logon denied
	//   ORA-28000: the account is locked
	retryableAuthErrorPattern = regexp.MustCompile(`(?i)\bORA-0?(1045|28000)\b`)
)

const (
	// Healthy is the healthy status of the database.
	Healthy HealthStatus = "Healthy"
	// Unhealthy is the unhealthy status of the database.
	Unhealthy HealthStatus = "Unhealthy"
	// Unknown is the unknown status of the database.
	Unknown HealthStatus = "Unknown"
)

type (
	gceInterface interface {
		GetSecret(ctx context.Context, projectID, secretName string) (string, error)
	}

	dbPinger interface {
		PingContext(ctx context.Context) error
	}

	// HealthStatus is the health status of a database.
	HealthStatus string

	// ServiceHealth holds the health information for a specific service.
	ServiceHealth struct {
		Status      HealthStatus
		LastChecked time.Time
		Message     string // Optional message (e.g., reason for unhealthy status)
	}

	// MetricCollector holds the parameters required for metric collection.
	MetricCollector struct {
		Config                  *configpb.Configuration
		TimeSeriesCreator       cloudmonitoring.TimeSeriesCreator
		BackOffs                *cloudmonitoring.BackOffIntervals
		GCEService              gceInterface
		createWorkerPoolRoutine *recovery.RecoverableRoutine
		startTime               *tspb.Timestamp
		mu                      sync.Mutex
		connections             map[string]*sql.DB
		failCount               map[string]int
		authError               map[string]bool
		authRetryAt             map[string]time.Time // Set only for retryable auth errors.
		skipMsgLogged           map[string]bool
	}

	// connectionParameters holds connection parameters for the database.
	connectionParameters struct {
		Host        string `json:"host"`
		Port        int    `json:"port"`
		Username    string `json:"username"`
		Password    secret.String
		ServiceName string `json:"service_name"`
	}

	// queryOptions holds the parameters required to query the database.
	queryOptions struct {
		db            *sql.DB
		query         *configpb.Query
		timeout       int64
		runningSum    map[timeSeriesKey]prevVal
		serviceName   string
		collector     *MetricCollector
		defaultLabels map[string]string
	}

	// timeSeriesKey uniquely identifies each timeseries and is used as a key in the runningSum map.
	timeSeriesKey struct {
		MetricType   string
		MetricKind   string
		MetricLabels string
	}

	// prevVal struct stores the value of the last datapoint in the timeseries. It is needed to build
	// a cumulative timeseries which uses the previous data point value and timestamp since the process
	// started.
	prevVal struct {
		val       any
		startTime *tspb.Timestamp
	}

	// databaseInfo holds the result of the dbViewQuery query.
	databaseInfo struct {
		DBID         string
		DBUniqueName string
		DatabaseRole string
		PdbName      string
	}
)

// PingDB checks connectivity for all configured Oracle databases.
func PingDB(ctx context.Context, gceService gceInterface, config *configpb.Configuration) error {
	conParams, err := readConnectionParameters(ctx, gceService, config)
	if err != nil {
		return err
	}
	for _, params := range conParams {
		urlOptions := map[string]string{
			"dba privilege": "sysdg", // sysdg system privilege is required to connect to a closed standby.
		}
		connStr := go_ora.BuildUrl(params.Host, params.Port, params.ServiceName, params.Username, params.Password.SecretValue(), urlOptions)
		db, err := sql.Open("oracle", connStr)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.PingContext(ctx); err != nil {
			return err
		}
	}
	return nil
}

// openConnections connects to all the databases specified in the connection parameters.
// maxConns bounds the pool so that sessions are reused across collection intervals instead of
// logging in again on every tick (database/sql keeps only 2 idle connections by default). This
// also bounds the number of concurrent failed logins after a credential change.
func openConnections(ctx context.Context, conParams []connectionParameters, maxConns int) map[string]*sql.DB {
	connections := make(map[string]*sql.DB)
	for _, params := range conParams {
		urlOptions := map[string]string{
			"dba privilege": "sysdg", // sysdg system privilege is required to connect to a closed standby.
		}
		connStr := go_ora.BuildUrl(params.Host, params.Port, params.ServiceName, params.Username, params.Password.SecretValue(), urlOptions)
		conn, err := sql.Open("oracle", connStr)
		if err != nil {
			log.CtxLogger(ctx).Errorw("Failed to open database connection", "error", err, "connection_parameters", params)
			usagemetrics.Error(usagemetrics.OracleConnectionFailure)
			continue
		}
		conn.SetMaxOpenConns(maxConns)
		conn.SetMaxIdleConns(maxConns)
		pingCtx, cancel := context.WithTimeout(ctx, startupQueryTimeout)
		err = conn.PingContext(pingCtx)
		cancel()
		if err != nil {
			log.CtxLogger(ctx).Errorw("Failed to ping the database", "error", err, "connection_parameters", params)
			usagemetrics.Error(usagemetrics.OraclePingFailure)
			continue
		}
		logPasswordFileFormat(ctx, conn, params.ServiceName)
		connections[params.ServiceName] = conn
	}
	return connections
}

// logPasswordFileFormat logs the password file format once per service. Failed SYSDG logins only
// count toward FAILED_LOGIN_ATTEMPTS with a 12.2 format password file.
func logPasswordFileFormat(ctx context.Context, db *sql.DB, serviceName string) {
	ctx, cancel := context.WithTimeout(ctx, startupQueryTimeout)
	defer cancel()
	var format sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT format FROM v$passwordfile_info WHERE ROWNUM = 1`).Scan(&format); err != nil {
		log.CtxLogger(ctx).Debugw("Could not read password file format", "service_name", serviceName, "error", err)
		return
	}
	log.CtxLogger(ctx).Infow("Oracle password file format", "service_name", serviceName, "format", format.String)
}

// New initializes and returns the MetricCollector struct.
func New(ctx context.Context, config *configpb.Configuration) (*MetricCollector, error) {
	gceService, err := gce.NewGCEClient(ctx)
	if err != nil {
		usagemetrics.Error(usagemetrics.GCEServiceCreationFailure)
		return nil, fmt.Errorf("initializing GCE services: %w", err)
	}

	metricClient, err := monitoring.NewMetricClient(
		ctx,
		option.WithGRPCDialOption(grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                monitoringKeepaliveTime,
			Timeout:             monitoringKeepaliveTimeout,
			PermitWithoutStream: true,
		})),
	)
	if err != nil {
		usagemetrics.Error(usagemetrics.MetricClientCreationFailure)
		return nil, fmt.Errorf("creating metric service client: %w", err)
	}

	conParams, err := readConnectionParameters(ctx, gceService, config)
	if err != nil {
		usagemetrics.Error(usagemetrics.ConnectionParametersReadFailure)
		return nil, fmt.Errorf("fetching secret data from Secret Manager: %w", err)
	}
	log.CtxLogger(ctx).Debugw("Successfully read connection parameters", "connection_parameters", conParams)

	maxConns := max(1, int(config.GetOracleConfiguration().GetOracleMetrics().GetMaxExecutionThreads()))
	return &MetricCollector{
		connections:       openConnections(ctx, conParams, maxConns),
		Config:            config,
		TimeSeriesCreator: metricClient,
		BackOffs:          cloudmonitoring.NewDefaultBackOffIntervals(),
		GCEService:        gceService,
		startTime:         tspb.Now(),
		failCount:         make(map[string]int),
		authError:         make(map[string]bool),
		authRetryAt:       make(map[string]time.Time),
		skipMsgLogged:     make(map[string]bool),
	}, nil
}

// createHealthMetrics creates health metrics for all the databases.
func createHealthMetrics(ctx context.Context, statusData map[string]*ServiceHealth, cfg *configpb.Configuration) []*mrpb.TimeSeries {
	timeSeries := []*mrpb.TimeSeries{}
	for serviceName, serviceHealth := range statusData {
		ts := &mrpb.TimeSeries{
			Metric: &mpb.Metric{
				Type:   metricURL + "/health",
				Labels: map[string]string{"service_name": serviceName},
			},
			Resource: &mrespb.MonitoredResource{
				Type: "gce_instance",
				Labels: map[string]string{
					"project_id":  cfg.GetCloudProperties().GetProjectId(),
					"instance_id": cfg.GetCloudProperties().GetInstanceId(),
					"zone":        cfg.GetCloudProperties().GetZone(),
				},
			},
			Points: []*mrpb.Point{
				{
					Interval: &cpb.TimeInterval{
						EndTime: tspb.New(serviceHealth.LastChecked),
					},
					Value: &cpb.TypedValue{
						Value: &cpb.TypedValue_BoolValue{
							BoolValue: serviceHealth.Status == Healthy,
						},
					},
				},
			},
		}
		timeSeries = append(timeSeries, ts)
	}
	return timeSeries
}

// checkDatabaseHealth runs the health query against every connection. Services with a previously
// recorded authentication error are reported as Unhealthy without querying the database again to
// prevent user lockout, except for periodic retries after a retryable authentication error.
func (c *MetricCollector) checkDatabaseHealth(ctx context.Context) map[string]*ServiceHealth {
	statusData := make(map[string]*ServiceHealth)

	for serviceName, db := range c.connections {
		health := &ServiceHealth{Status: Unhealthy, LastChecked: time.Now()}
		statusData[serviceName] = health
		if c.shouldSkipService(ctx, serviceName) {
			health.Message = "health check skipped due to a previous authentication error"
			continue
		}
		// QueryRowContext closes the rows, surfaces iteration errors, and returns sql.ErrNoRows if the
		// query returns no rows.
		var result int
		if err := db.QueryRowContext(ctx, healthQuery).Scan(&result); err != nil {
			c.recordAuthError(ctx, serviceName, err, "source", "health_check")
			health.Message = fmt.Sprintf("health query failed: %v", err)
			continue
		}
		c.clearAuthError(ctx, serviceName)
		health.Status = Healthy
	}
	return statusData
}

type timeoutTimeSeriesCreator struct {
	creator cloudmonitoring.TimeSeriesCreator
	timeout time.Duration
}

func (t *timeoutTimeSeriesCreator) CreateTimeSeries(ctx context.Context, req *monitoringpb.CreateTimeSeriesRequest, opts ...gax.CallOption) error {
	if t.timeout <= 0 {
		return t.creator.CreateTimeSeries(ctx, req, opts...)
	}
	attemptCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	return t.creator.CreateTimeSeries(attemptCtx, req, opts...)
}

// sendTimeSeries sends metrics to Cloud Monitoring with an overall sendTimeSeriesTimeout budget
// and a shorter createTimeSeriesTimeout per RPC attempt so retries can run after a stalled call.
func (c *MetricCollector) sendTimeSeries(ctx context.Context, ts []*mrpb.TimeSeries) (int, int, error) {
	sendCtx, sendCancel := context.WithTimeout(ctx, sendTimeSeriesTimeout)
	defer sendCancel()
	creator := &timeoutTimeSeriesCreator{
		creator: c.TimeSeriesCreator,
		timeout: createTimeSeriesTimeout,
	}
	return cloudmonitoring.SendTimeSeries(sendCtx, ts, creator, c.BackOffs, c.Config.GetCloudProperties().GetProjectId())
}

// SendHealthMetricsToCloudMonitoring sends health metrics to Cloud Monitoring.
func (c *MetricCollector) SendHealthMetricsToCloudMonitoring(ctx context.Context) []*mrpb.TimeSeries {
	statusData := c.checkDatabaseHealth(ctx)
	ts := createHealthMetrics(ctx, statusData, c.Config)

	sent, batchCount, err := c.sendTimeSeries(ctx, ts)
	if err != nil {
		log.CtxLogger(ctx).Errorw("Failed to send health metrics to Cloud Monitoring", "error", err)
		usagemetrics.Error(usagemetrics.OracleMetricCollectionFailure)
		return nil
	}
	log.CtxLogger(ctx).Debugw("Successfully sent health metrics to Cloud Monitoring", "sent", sent, "batches", batchCount)
	return ts
}

// isAuthError returns true if the error is related to Oracle authentication.
func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	return permanentAuthErrorPattern.MatchString(err.Error()) || retryableAuthErrorPattern.MatchString(err.Error())
}

// hasAuthError reports whether an authentication error has been recorded for serviceName.
// Auth errors are tracked per service because all queries for a service share a single
// connection pool and set of credentials.
func (c *MetricCollector) hasAuthError(serviceName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.authError[serviceName]
}

// shouldSkipService returns true if an authentication error has been recorded for serviceName,
// logging a warning the first time the service is skipped. For a retryable authentication error,
// it returns false once every authRetryInterval so that a single caller can retry the login. If
// that retry fails with a non-auth error (e.g. the listener is down), the service stays disabled
// until the next retry.
func (c *MetricCollector) shouldSkipService(ctx context.Context, serviceName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.authError[serviceName] {
		return false
	}
	if retryAt, ok := c.authRetryAt[serviceName]; ok && !time.Now().Before(retryAt) {
		// Other callers keep skipping until this one succeeds (clearAuthError) or fails again.
		c.authRetryAt[serviceName] = time.Now().Add(authRetryInterval)
		log.CtxLogger(ctx).Infow("Retrying service after a retryable authentication error", "service_name", serviceName)
		return false
	}
	if !c.skipMsgLogged[serviceName] {
		if c.skipMsgLogged == nil {
			c.skipMsgLogged = make(map[string]bool)
		}
		c.skipMsgLogged[serviceName] = true
		log.CtxLogger(ctx).Warnw("Skipping all queries for service due to authentication error to prevent user lockout", "service_name", serviceName)
	}
	return true
}

// recordAuthError marks serviceName as having an authentication error if err is one. Retryable
// errors schedule a retry after authRetryInterval; other errors disable the service until the agent
// is restarted, including when a retry fails with one. When a service is first disabled, or a retry
// turns into a permanent disable, it logs the error (with the optional keysAndValues) and reports a
// usage metric, regardless of which step (health check, database info, or query) detected it.
// Returns true if err is an authentication error, in which case callers should not log or report
// err again.
func (c *MetricCollector) recordAuthError(ctx context.Context, serviceName string, err error, keysAndValues ...any) bool {
	if !isAuthError(err) {
		return false
	}
	permanent := permanentAuthErrorPattern.MatchString(err.Error())
	c.mu.Lock()
	if c.authError == nil {
		c.authError = make(map[string]bool)
	}
	if c.authRetryAt == nil {
		c.authRetryAt = make(map[string]time.Time)
	}
	firstSeen := !c.authError[serviceName]
	_, wasRetryable := c.authRetryAt[serviceName]
	c.authError[serviceName] = true
	// A permanent disable is never downgraded to a retryable one.
	if !permanent && (firstSeen || wasRetryable) {
		c.authRetryAt[serviceName] = time.Now().Add(authRetryInterval)
	} else {
		delete(c.authRetryAt, serviceName)
	}
	report := firstSeen || (permanent && wasRetryable)
	c.mu.Unlock()
	// Log and report outside the lock: usagemetrics.Error may call the metadata server.
	if report {
		action := "Verify the username, the password in Secret Manager, and that the user has the SYSDG " +
			"privilege (connecting AS SYSDG without it also returns ORA-01017), then restart the agent."
		if !permanent {
			action = fmt.Sprintf("Check that the account is unlocked and has CREATE SESSION; will retry in %v.", authRetryInterval)
		}
		fields := append([]any{"service_name", serviceName, "error", err, "retryable", !permanent}, keysAndValues...)
		log.CtxLogger(ctx).Errorw("Oracle authentication failed; disabling metric collection for this service "+
			"to prevent locking out the database user. "+action, fields...)
		usagemetrics.Error(usagemetrics.OracleAuthenticationFailure)
	}
	return true
}

// clearAuthError re-enables serviceName after a successful query, logging if it had been disabled
// by an authentication error.
func (c *MetricCollector) clearAuthError(ctx context.Context, serviceName string) {
	c.mu.Lock()
	wasDisabled := c.authError[serviceName]
	delete(c.authError, serviceName)
	delete(c.authRetryAt, serviceName)
	delete(c.skipMsgLogged, serviceName)
	c.mu.Unlock()
	if wasDisabled {
		log.CtxLogger(ctx).Infow("Authentication recovered, re-enabling queries for service", "service_name", serviceName)
	}
}

// recordQueryFailure increments the failure count for the query and records an authentication
// error for the service if err is one. Returns the updated failure count and whether err is an
// authentication error (already logged and reported by recordAuthError).
func (c *MetricCollector) recordQueryFailure(ctx context.Context, serviceName, queryName string, err error) (int, bool) {
	key := fmt.Sprintf("%s:%s", serviceName, queryName)
	c.mu.Lock()
	if c.failCount == nil {
		c.failCount = make(map[string]int)
	}
	c.failCount[key]++
	count := c.failCount[key]
	c.mu.Unlock()
	isAuth := c.recordAuthError(ctx, serviceName, err, "query_name", queryName, "fail_count", count)
	return count, isAuth
}

// handleQueryFailure records a query failure and logs it. Auth errors are logged and reported once
// by recordAuthError. Non-auth failures are logged at error level and reported to usage metrics only
// for the first maxReportedQueryFailures consecutive failures, to limit noise from persistent errors.
func (c *MetricCollector) handleQueryFailure(ctx context.Context, msg, serviceName, queryName string, err error) {
	failCount, isAuth := c.recordQueryFailure(ctx, serviceName, queryName, err)
	switch {
	case isAuth:
		// Already logged and reported by recordAuthError.
	case failCount < maxReportedQueryFailures:
		log.CtxLogger(ctx).Errorw(msg, "query_name", queryName, "service_name", serviceName, "fail_count", failCount, "error", err)
		usagemetrics.Error(usagemetrics.OracleMetricCollectionFailure)
	case failCount == maxReportedQueryFailures:
		log.CtxLogger(ctx).Errorw(msg+"; suppressing further error logs for this query until it succeeds", "query_name", queryName, "service_name", serviceName, "fail_count", failCount, "error", err)
		usagemetrics.Error(usagemetrics.OracleMetricCollectionFailure)
	default:
		log.CtxLogger(ctx).Debugw(msg, "query_name", queryName, "service_name", serviceName, "fail_count", failCount, "error", err)
	}
}

// resetQueryFailure clears the consecutive failure count for the query, logging a recovery message
// if failures had been suppressed.
func (c *MetricCollector) resetQueryFailure(ctx context.Context, serviceName, queryName string) {
	key := fmt.Sprintf("%s:%s", serviceName, queryName)
	c.mu.Lock()
	prev := c.failCount[key]
	delete(c.failCount, key)
	c.mu.Unlock()
	if prev >= maxReportedQueryFailures {
		log.CtxLogger(ctx).Infow("Query succeeded after consecutive failures", "query_name", queryName, "service_name", serviceName, "previous_fail_count", prev)
	}
}

// SendDefaultMetricsToCloudMonitoring submits a task for each database connection to the worker pool.
// Each task executes a query from default_queries.json and sends the results as metrics to Cloud Monitoring.
func (c *MetricCollector) SendDefaultMetricsToCloudMonitoring(ctx context.Context) []*mrpb.TimeSeries {
	queryNamesMap := queryMap(c.Config.GetOracleConfiguration().GetOracleMetrics().GetQueries())
	var queryNames []string
	for qn := range queryNamesMap {
		queryNames = append(queryNames, qn)
	}

	timeseries := []*mrpb.TimeSeries{}

	maxExecutionThreads := int(c.Config.GetOracleConfiguration().GetOracleMetrics().GetMaxExecutionThreads())
	wp := workerpool.New(maxExecutionThreads)

	for serviceName, db := range c.connections {
		if c.shouldSkipService(ctx, serviceName) {
			continue
		}
		dbInfo, err := fetchDatabaseInfo(ctx, db)
		if err != nil {
			if !c.recordAuthError(ctx, serviceName, err, "source", "fetch_database_info") {
				log.CtxLogger(ctx).Errorw("Failed to fetch database information from v$database view", "error", err, "service_name", serviceName)
			}
			continue
		}
		c.clearAuthError(ctx, serviceName)

		// Submit a task for each query to the workerpool.
		for _, qn := range queryNames {
			query, ok := queryNamesMap[qn]
			if !ok {
				log.CtxLogger(ctx).Warnw("Query not found", "query_name", qn)
				continue
			}
			if !isQueryAllowedForRole(query, dbInfo.DatabaseRole) {
				continue
			}
			wp.Submit(func() {
				ts := executeQueryAndSendMetrics(ctx, queryOptions{
					db:            db,
					query:         query,
					timeout:       c.Config.GetOracleConfiguration().GetOracleMetrics().GetQueryTimeout().GetSeconds(),
					collector:     c,
					runningSum:    make(map[timeSeriesKey]prevVal),
					serviceName:   serviceName,
					defaultLabels: map[string]string{"dbid": dbInfo.DBID, "db_unique_name": dbInfo.DBUniqueName, "pdb_name": dbInfo.PdbName},
				})
				c.mu.Lock()
				timeseries = append(timeseries, ts...)
				c.mu.Unlock()
			})
		}
	}
	wp.StopWait()
	return timeseries
}

// executeQueryAndSendMetrics() executes the SQL query, packages the results into time series,
// and sends them as metrics to Cloud Monitoring.
func executeQueryAndSendMetrics(ctx context.Context, opts queryOptions) []*mrpb.TimeSeries {
	queryName := opts.query.GetName()
	// Bail out if another worker detected an authentication error for this service, to avoid
	// further failed logins that could lock out the database user.
	if opts.collector.hasAuthError(opts.serviceName) {
		return nil
	}
	ctxTimeout, cancel := context.WithTimeout(ctx, time.Second*time.Duration(opts.timeout))
	defer cancel()

	cols := createColumns(opts.query.GetColumns())
	if cols == nil {
		opts.collector.handleQueryFailure(ctx, "No columns specified for query", opts.serviceName, queryName, nil)
		return nil
	}

	rows, err := opts.db.QueryContext(ctxTimeout, opts.query.GetSql())
	if err != nil {
		opts.collector.handleQueryFailure(ctx, "Failed to execute query", opts.serviceName, queryName, err)
		return nil
	}
	defer rows.Close()

	var ts []*mrpb.TimeSeries
	for rows.Next() {
		if err := rows.Scan(cols...); err != nil {
			opts.collector.handleQueryFailure(ctx, "Failed to scan row", opts.serviceName, queryName, err)
			return nil
		}
		ts = append(ts, createMetricsForRow(ctx, opts, cols, opts.defaultLabels)...)
	}
	if err := rows.Err(); err != nil {
		opts.collector.handleQueryFailure(ctx, "Failed while iterating rows", opts.serviceName, queryName, err)
		return nil
	}
	opts.collector.resetQueryFailure(ctx, opts.serviceName, queryName)

	// Use a separate timeout for sending metrics so that QueryTimeout only bounds SQL execution and
	// scanning, and Cloud Monitoring retries (BackOffs) have room to complete.
	sent, batchCount, err := opts.collector.sendTimeSeries(ctx, ts)
	if err != nil {
		log.CtxLogger(ctx).Errorw("Failed to send metrics to Cloud Monitoring", "query_name", queryName, "service_name", opts.serviceName, "error", err)
		usagemetrics.Error(usagemetrics.OracleMetricCollectionFailure)
		return nil
	}
	log.CtxLogger(ctx).Debugw("Successfully queried database and sent metrics to Cloud Monitoring", "query_name", queryName, "service_name", opts.serviceName, "sent", sent, "batches", batchCount)
	return ts
}

// createMetricsForRow creates metrics for each row returned by the query.
func createMetricsForRow(ctx context.Context, opts queryOptions, cols []any, defaultLabels map[string]string) []*mrpb.TimeSeries {
	labels := createLabels(opts.query, cols)

	// Merge defaultLabels into labels, overwriting existing values.
	maps.Copy(labels, defaultLabels)

	var metrics []*mrpb.TimeSeries
	for i, c := range opts.query.GetColumns() {
		switch c.GetMetricType() {
		case configpb.MetricType_METRIC_GAUGE:
			if metric, ok := createGaugeMetric(c, cols[i], labels, opts, tspb.Now()); ok {
				metrics = append(metrics, metric)
			}
		case configpb.MetricType_METRIC_CUMULATIVE:
			if metric, ok := createCumulativeMetric(ctx, c, cols[i], labels, opts, tspb.Now()); ok {
				metrics = append(metrics, metric)
			}
		case configpb.MetricType_METRIC_LABEL:
			// Labels are handled by createLabels()
		default:
			log.CtxLogger(ctx).Warnw("Unsupported metric type", "metric_type", c.GetMetricType())
		}
	}
	return metrics
}

// fetchDatabaseInfo executes the dbViewQuery query to fetch database info.
func fetchDatabaseInfo(ctx context.Context, db *sql.DB) (*databaseInfo, error) {
	rows, err := db.QueryContext(ctx, dbViewQuery)
	if err != nil {
		return nil, fmt.Errorf("executing %s query: %w", dbViewQuery, err)
	}
	defer rows.Close()

	var dbid, dbUniqueName, databaseRole string
	var pdbName sql.NullString

	for rows.Next() {
		if err := rows.Scan(&dbid, &dbUniqueName, &databaseRole, &pdbName); err != nil {
			return nil, fmt.Errorf("scanning row from v$database and v$pdb views: %w", err)
		}
	}
	return &databaseInfo{
		DBID:         dbid,
		DBUniqueName: dbUniqueName,
		DatabaseRole: databaseRole,
		PdbName:      pdbName.String,
	}, nil
}

// createLabels creates a map of metric labels for the given query.
func createLabels(query *configpb.Query, cols []any) map[string]string {
	labels := map[string]string{}
	for i, c := range query.GetColumns() {
		if c.GetMetricType() == configpb.MetricType_METRIC_LABEL {
			// String type is enforced by the config validator for METRIC_LABEL.
			// Type asserting to a pointer due to the coupling with sql.Rows.Scan() populating the columns as such.
			if result, ok := cols[i].(*string); ok {
				labels[c.GetName()] = *result
			}
		}
	}
	return labels
}

// createColumns creates pointers to the types defined in the configuration for each column in a query.
func createColumns(queryColumns []*configpb.Column) []any {
	if len(queryColumns) == 0 {
		return nil
	}
	cols := make([]any, len(queryColumns))
	for i, c := range queryColumns {
		var col any
		switch c.GetValueType() {
		case configpb.ValueType_VALUE_INT64:
			col = new(int64)
		case configpb.ValueType_VALUE_DOUBLE:
			col = new(float64)
		case configpb.ValueType_VALUE_BOOL:
			col = new(bool)
		case configpb.ValueType_VALUE_STRING:
			col = new(string)
		default:
			// Rows.Scan() is able to populate any cell as *interface{} by
			// "copying the value provided by the underlying driver without conversion".
			// Reference: https://pkg.go.dev/database/sql#Rows.Scan
			col = new(any)
		}
		cols[i] = col
	}
	return cols
}

// createGaugeMetric builds a cloud monitoring time series with a boolean, int, or float point value for the specified column.
func createGaugeMetric(c *configpb.Column, val any, labels map[string]string, opts queryOptions, timestamp *tspb.Timestamp) (*mrpb.TimeSeries, bool) {
	metricPath := metricURL + "/" + opts.query.GetName() + "/" + c.GetName()
	if c.GetNameOverride() != "" {
		metricPath = metricURL + "/" + c.GetNameOverride()
	}

	ts := timeseries.Params{
		CloudProp:    convertCloudProperties(opts.collector.Config.GetCloudProperties()),
		MetricType:   metricPath,
		MetricLabels: labels,
		Timestamp:    timestamp,
	}

	// Type asserting to pointers due to the coupling with sql.Rows.Scan() populating the columns as such.
	switch c.GetValueType() {
	case configpb.ValueType_VALUE_INT64:
		if result, ok := val.(*int64); ok {
			ts.Int64Value = *result
		}
		return timeseries.BuildInt(ts), true
	case configpb.ValueType_VALUE_DOUBLE:
		if result, ok := val.(*float64); ok {
			ts.Float64Value = *result
		}
		return timeseries.BuildFloat64(ts), true
	case configpb.ValueType_VALUE_BOOL:
		if result, ok := val.(*bool); ok {
			ts.BoolValue = *result
		}
		return timeseries.BuildBool(ts), true
	default:
		return nil, false
	}
}

// createCumulativeMetric builds a cloudmonitoring timeseries with an int or float point value for
// the specified column. It returns (nil, false) when it is unable to build the timeseries.
func createCumulativeMetric(ctx context.Context, c *configpb.Column, val any, labels map[string]string, opts queryOptions, endTime *tspb.Timestamp) (*mrpb.TimeSeries, bool) {
	metricPath := metricURL + "/" + opts.query.GetName() + "/" + c.GetName()
	if c.GetNameOverride() != "" {
		metricPath = metricURL + "/" + c.GetNameOverride()
	}

	ts := timeseries.Params{
		CloudProp:    convertCloudProperties(opts.collector.Config.GetCloudProperties()),
		MetricType:   metricPath,
		MetricLabels: labels,
		Timestamp:    endTime,
		StartTime:    opts.collector.startTime,
		MetricKind:   mpb.MetricDescriptor_CUMULATIVE,
	}
	tsKey := prepareKey(metricPath, ts.MetricKind.String(), labels)

	// Type asserting to pointers due to the coupling with sql.Rows.Scan() populating the columns as such.
	switch c.GetValueType() {
	case configpb.ValueType_VALUE_INT64:
		if result, ok := val.(*int64); ok {
			ts.Int64Value = *result
		}
		if lastVal, ok := opts.runningSum[tsKey]; ok {
			log.CtxLogger(ctx).Debugw("Found already existing key.", "Key", tsKey, "prevVal", lastVal)
			ts.Int64Value = ts.Int64Value + lastVal.val.(int64)
			ts.StartTime = lastVal.startTime
		}
		opts.runningSum[tsKey] = prevVal{val: ts.Int64Value, startTime: ts.StartTime}
		return timeseries.BuildInt(ts), true
	case configpb.ValueType_VALUE_DOUBLE:
		if result, ok := val.(*float64); ok {
			ts.Float64Value = *result
		}
		if lastVal, ok := opts.runningSum[tsKey]; ok {
			log.CtxLogger(ctx).Debugw("Found already existing key.", "Key", tsKey, "prevVal", lastVal)
			ts.Float64Value = ts.Float64Value + lastVal.val.(float64)
			ts.StartTime = lastVal.startTime
		}
		opts.runningSum[tsKey] = prevVal{val: ts.Float64Value, startTime: ts.StartTime}
		return timeseries.BuildFloat64(ts), true
	default:
		return nil, false
	}
}

func readConnectionParameters(ctx context.Context, gceService gceInterface, config *configpb.Configuration) ([]connectionParameters, error) {
	params := config.GetOracleConfiguration().GetOracleMetrics().GetConnectionParameters()
	var result []connectionParameters

	for _, p := range params {
		secretData, err := gceService.GetSecret(ctx, p.GetSecret().GetProjectId(), p.GetSecret().GetSecretName())
		if err != nil {
			return nil, fmt.Errorf("retrieving secret from Secret Manager for connection parameters %v: %w", p, err)
		}
		result = append(result, connectionParameters{
			Username:    p.GetUsername(),
			Password:    secret.String(strings.TrimSuffix(secretData, "\n")),
			ServiceName: p.GetServiceName(),
			Host:        p.GetHost(),
			Port:        int(p.GetPort()),
		})
	}

	return result, nil
}

// prepareKey creates the key which can be used to group a timeseries
// based on MetricType, MetricKind and MetricLabels.
func prepareKey(mtype, mkind string, labels map[string]string) timeSeriesKey {
	tsk := timeSeriesKey{
		MetricType: mtype,
		MetricKind: mkind,
	}
	var metricLabels []string
	for k, v := range labels {
		metricLabels = append(metricLabels, k+":"+v)
	}
	sort.Strings(metricLabels)
	tsk.MetricLabels = strings.Join(metricLabels, ",")
	return tsk
}

// queryMap returns a map of query names to query objects.
func queryMap(queries []*configpb.Query) map[string]*configpb.Query {
	res := make(map[string]*configpb.Query)
	for _, q := range queries {
		res[q.GetName()] = q
	}
	return res
}

// convertCloudProperties converts Cloud Properties proto to CloudProperties struct.
func convertCloudProperties(cp *configpb.CloudProperties) *metadataserver.CloudProperties {
	return &metadataserver.CloudProperties{
		ProjectID:        cp.GetProjectId(),
		InstanceID:       cp.GetInstanceId(),
		Zone:             cp.GetZone(),
		InstanceName:     cp.GetInstanceName(),
		Image:            cp.GetImage(),
		NumericProjectID: cp.GetNumericProjectId(),
		Region:           cp.GetRegion(),
	}
}

// isQueryAllowedForRole determines if the query is allowed to run for a given database role.
func isQueryAllowedForRole(query *configpb.Query, role string) bool {
	if query.GetDisabled() {
		return false
	}
	switch query.GetDatabaseRole() {
	case configpb.Query_PRIMARY:
		return role == "PRIMARY"
	case configpb.Query_STANDBY:
		return strings.Contains(role, "STANDBY")
	case configpb.Query_BOTH:
		return true
	default:
		return false
	}
}
