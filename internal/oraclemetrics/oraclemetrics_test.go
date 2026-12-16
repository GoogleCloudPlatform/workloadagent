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

package oraclemetrics

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	// database/sql driver for sqlite

	_ "github.com/mattn/go-sqlite3"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/cloudmonitoring"
	cmfake "github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/cloudmonitoring/fake"
	gcefake "github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce/fake"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce/metadataserver"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/log"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/secret"

	mpb "google.golang.org/genproto/googleapis/api/metric"
	mrespb "google.golang.org/genproto/googleapis/api/monitoredres"
	cpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	monitoringpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	mrpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	dpb "google.golang.org/protobuf/types/known/durationpb"
	tspb "google.golang.org/protobuf/types/known/timestamppb"
	configpb "github.com/GoogleCloudPlatform/workloadagent/protos/configuration"
)

var (
	defaultCollector = MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId:  "test-project",
				Zone:       "test-zone",
				InstanceId: "123456",
			},
			OracleConfiguration: &configpb.OracleConfiguration{
				Enabled: proto.Bool(true),
				OracleMetrics: &configpb.OracleMetrics{
					Enabled: proto.Bool(true),
				},
			},
		},
		GCEService: &gcefake.TestGCE{
			GetSecretResp: []string{"fakePassword"},
			GetSecretErr:  []error{nil},
		},
		BackOffs:  cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
		startTime: &tspb.Timestamp{Seconds: 0},
	}
	defaultTimestamp = &tspb.Timestamp{Seconds: 123}
	defaultQuery     = &configpb.Query{
		Columns: []*configpb.Column{
			{},
		},
	}
)

func TestMain(t *testing.M) {
	log.SetupLoggingForTest()
	os.Exit(t.Run())
}

func newTimeSeriesKey(metricType, metricLabels string) timeSeriesKey {
	tsk := timeSeriesKey{
		MetricKind:   mpb.MetricDescriptor_CUMULATIVE.String(),
		MetricType:   metricType,
		MetricLabels: metricLabels,
	}
	return tsk
}

func newDefaultMetrics() *mrpb.TimeSeries {
	return &mrpb.TimeSeries{
		MetricKind: mpb.MetricDescriptor_GAUGE,
		Resource: &mrespb.MonitoredResource{
			Type: "gce_instance",
			Labels: map[string]string{
				"project_id":  "test-project",
				"zone":        "test-zone",
				"instance_id": "123456",
			},
		},
		Points: []*mrpb.Point{
			{
				Interval: &cpb.TimeInterval{
					StartTime: tspb.New(time.Unix(123, 0)),
					EndTime:   tspb.New(time.Unix(123, 0)),
				},
				Value: &cpb.TypedValue{},
			},
		},
	}
}

func newDefaultCumulativeMetric(st, et int64) *mrpb.TimeSeries {
	return &mrpb.TimeSeries{
		MetricKind: mpb.MetricDescriptor_CUMULATIVE,
		Resource: &mrespb.MonitoredResource{
			Type: "gce_instance",
			Labels: map[string]string{
				"project_id":  "test-project",
				"zone":        "test-zone",
				"instance_id": "123456",
			},
		},
		Points: []*mrpb.Point{
			{
				Interval: &cpb.TimeInterval{
					StartTime: tspb.New(time.Unix(st, 0)),
					EndTime:   tspb.New(time.Unix(et, 0)),
				},
				Value: &cpb.TypedValue{},
			},
		},
	}
}

func TestReadConnectionParameters(t *testing.T) {
	tests := []struct {
		name       string
		want       []connectionParameters
		wantErr    bool
		config     *configpb.Configuration
		gceService gceInterface
	}{
		{
			name: "Success",
			gceService: &gcefake.TestGCE{
				GetSecretResp: []string{"password1", "password2"},
				GetSecretErr:  []error{nil, nil},
			},
			want: []connectionParameters{
				{Username: "user1", Password: secret.String("password1"), ServiceName: "orcl1"},
				{Username: "user2", Password: secret.String("password2"), ServiceName: "orcl2"},
			},
			config: &configpb.Configuration{
				OracleConfiguration: &configpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &configpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Username: "user1",
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project1",
									SecretName: "my-secret1",
								},
								ServiceName: "orcl1",
							},
							{
								Username: "user2",
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project2",
									SecretName: "my-secret2",
								},
								ServiceName: "orcl2",
							},
						},
					},
				},
			},
		},
		{
			name: "Strip trailing newline character",
			gceService: &gcefake.TestGCE{
				GetSecretResp: []string{"password1\n"},
				GetSecretErr:  []error{nil, nil},
			},
			want: []connectionParameters{
				{Username: "user1", Password: secret.String("password1"), ServiceName: "orcl1"},
			},
			config: &configpb.Configuration{
				OracleConfiguration: &configpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &configpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Username: "user1",
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project1",
									SecretName: "my-secret1",
								},
								ServiceName: "orcl1",
							},
						},
					},
				},
			},
		},
		{
			name: "SecretNotFound",
			gceService: &gcefake.TestGCE{
				GetSecretResp: []string{"password"},
				GetSecretErr:  []error{errors.New("secret not found")},
			},
			want:    nil,
			wantErr: true,
			config: &configpb.Configuration{
				OracleConfiguration: &configpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &configpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Username: "user",
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project",
									SecretName: "my-secret",
								},
								ServiceName: "orcl",
							},
						},
					},
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readConnectionParameters(t.Context(), tc.gceService, tc.config)
			if err != nil && !tc.wantErr {
				t.Errorf("readConnectionParameters() returned unexpected error: %v", err)
			}
			if err == nil && tc.wantErr {
				t.Errorf("readConnectionParameters() did not return expected error")
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("readConnectionParameters() returned unexpected diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCreateMetricsForRow(t *testing.T) {
	// This test simulates a row with several GAUGE metrics (3), a couple LABELs (2).
	// The labels will be appended to each of the gauge metrics, making the number of gauge metrics (3) be the desired want value.
	query := &configpb.Query{
		Name: "testQuery",
		Columns: []*configpb.Column{
			{ValueType: configpb.ValueType_VALUE_INT64, Name: "testColInt", MetricType: configpb.MetricType_METRIC_GAUGE},
			{ValueType: configpb.ValueType_VALUE_DOUBLE, Name: "testColDouble", MetricType: configpb.MetricType_METRIC_GAUGE},
			{ValueType: configpb.ValueType_VALUE_BOOL, Name: "testColBool", MetricType: configpb.MetricType_METRIC_GAUGE},
			{ValueType: configpb.ValueType_VALUE_STRING, Name: "stringLabel", MetricType: configpb.MetricType_METRIC_LABEL},
			{ValueType: configpb.ValueType_VALUE_STRING, Name: "stringLabel2", MetricType: configpb.MetricType_METRIC_LABEL},
			{ValueType: configpb.ValueType_VALUE_DOUBLE, Name: "testColDouble2", MetricType: configpb.MetricType_METRIC_CUMULATIVE},
			// Add a misconfigured column (STRING cannot be GAUGE. This would be caught in the config validator) to kill mutants.
			{ValueType: configpb.ValueType_VALUE_STRING, Name: "misconfiguredCol", MetricType: configpb.MetricType_METRIC_GAUGE},
		},
	}
	cols := make([]any, len(query.Columns))
	cols[0], cols[1], cols[2], cols[3], cols[4], cols[5], cols[6] = new(int64), new(float64), new(bool), new(string), new(string), new(float64), new(string)

	runningSum := make(map[timeSeriesKey]prevVal)
	tsKey := newTimeSeriesKey("workload.googleapis.com/oracle/testQuery/testColDouble2", "sid:testSID,stringLabel2:,stringLabel:")
	runningSum[tsKey] = prevVal{val: float64(123.456), startTime: &tspb.Timestamp{Seconds: 0}}

	opts := queryOptions{
		query:       query,
		serviceName: "testSID",
		collector:   &defaultCollector,
		runningSum:  runningSum,
	}
	defaultLabels := map[string]string{"defaultLabel1": "test1", "defaultLabel2": "test2"}

	wantMetrics := 4
	got := createMetricsForRow(t.Context(), opts, cols, defaultLabels)
	gotMetrics := len(got)
	if gotMetrics != wantMetrics {
		t.Errorf("createMetricsForRow(%#v) = %d, want metrics length: %d", query, gotMetrics, wantMetrics)
	}

	// 2 correctly configured labels in the column plus 2 default labels.
	wantLabels := 4
	gotLabels := 0
	if len(got) > 0 {
		gotLabels = len(got[0].Metric.Labels)
	}
	if gotLabels != wantLabels {
		t.Errorf("createMetricsForRow(%#v) = %d, want labels length: %d", query, gotLabels, wantLabels)
	}
}

func TestCreateColumns(t *testing.T) {
	tests := []struct {
		name string
		cols []*configpb.Column
		want []any
	}{
		{
			name: "EmptyColumns",
			cols: nil,
			want: nil,
		},
		{
			name: "ColumnsWithMultipleTypes",
			cols: []*configpb.Column{
				{
					ValueType: configpb.ValueType_VALUE_BOOL,
				},
				{
					ValueType: configpb.ValueType_VALUE_STRING,
				},
				{
					ValueType: configpb.ValueType_VALUE_INT64,
				},
				{
					ValueType: configpb.ValueType_VALUE_DOUBLE,
				},
				{
					ValueType: configpb.ValueType_VALUE_UNSPECIFIED,
				},
			},
			want: []any{
				new(bool),
				new(string),
				new(int64),
				new(float64),
				new(any),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := createColumns(test.cols)

			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("createColumns(%#v) unexpected diff: (-want +got):\n%s", test.cols, diff)
			}
		})
	}
}

// For the following test, QueryResults.ReadRow() requires pointers in order to populate the column values.
// These values will eventually be passed to createGaugeMetric(). Simulate this behavior by creating pointers and populating them with a value.
func TestCreateGaugeMetric(t *testing.T) {
	tests := []struct {
		name       string
		column     *configpb.Column
		val        any
		want       *mrpb.TimeSeries
		wantMetric *mpb.Metric
		wantValue  *cpb.TypedValue
	}{
		{
			name:       "Int",
			column:     &configpb.Column{ValueType: configpb.ValueType_VALUE_INT64, Name: "testCol"},
			val:        proto.Int64(123),
			want:       newDefaultMetrics(),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 123}},
		},
		{
			name:       "Double",
			column:     &configpb.Column{ValueType: configpb.ValueType_VALUE_DOUBLE, Name: "testCol"},
			val:        proto.Float64(123.456),
			want:       newDefaultMetrics(),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_DoubleValue{DoubleValue: 123.456}},
		},
		{
			name:       "BoolWithNameOverride",
			column:     &configpb.Column{ValueType: configpb.ValueType_VALUE_BOOL, Name: "testCol", NameOverride: "override/metric/path"},
			val:        proto.Bool(true),
			want:       newDefaultMetrics(),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/override/metric/path", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_BoolValue{BoolValue: true}},
		},
		{
			name:   "Fails",
			column: &configpb.Column{ValueType: configpb.ValueType_VALUE_STRING, Name: "testCol"},
			val:    proto.String("test"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.want != nil {
				test.want.Metric = test.wantMetric
				test.want.Points[0].Value = test.wantValue
			}
			opts := queryOptions{
				query:       &configpb.Query{Name: "testQuery"},
				serviceName: "testSID",
				collector:   &defaultCollector,
				runningSum:  map[timeSeriesKey]prevVal{},
			}
			got, _ := createGaugeMetric(test.column, test.val, map[string]string{"abc": "def"}, opts, defaultTimestamp)
			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("createGaugeMetric(%#v) unexpected diff: (-want +got):\n%s", test.column, diff)
			}
		})
	}
}

func TestCreateCumulativeMetric(t *testing.T) {
	tests := []struct {
		name       string
		column     *configpb.Column
		val        any
		want       *mrpb.TimeSeries
		runningSum map[timeSeriesKey]prevVal
		wantMetric *mpb.Metric
		wantValue  *cpb.TypedValue
	}{
		{
			name:       "KeyDoesNotExistInCumulativeTimeSeriesInt",
			column:     &configpb.Column{ValueType: configpb.ValueType_VALUE_INT64, Name: "testCol", MetricType: configpb.MetricType_METRIC_CUMULATIVE},
			val:        proto.Int64(123),
			runningSum: map[timeSeriesKey]prevVal{},
			want:       newDefaultCumulativeMetric(0, 123),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 123}},
		},
		{
			name:       "KeyDoesNotExistInCumulativeTimeSeriesDouble",
			column:     &configpb.Column{ValueType: configpb.ValueType_VALUE_DOUBLE, Name: "testCol", MetricType: configpb.MetricType_METRIC_CUMULATIVE},
			val:        proto.Float64(123.23),
			runningSum: map[timeSeriesKey]prevVal{},
			want:       newDefaultCumulativeMetric(0, 123),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_DoubleValue{DoubleValue: 123.23}},
		},
		{
			name:   "KeyAlreadyExistInCumulativeTimeSeries",
			column: &configpb.Column{ValueType: configpb.ValueType_VALUE_INT64, Name: "testCol", MetricType: configpb.MetricType_METRIC_CUMULATIVE},
			val:    proto.Int64(123),
			runningSum: map[timeSeriesKey]prevVal{
				newTimeSeriesKey("workload.googleapis.com/oracle/testQuery/testCol", "abc:def"): {val: int64(123), startTime: &tspb.Timestamp{Seconds: 0}},
			},
			want:       newDefaultCumulativeMetric(0, 123),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 246}},
		},
		{
			name:   "CumulativeTimeSeriesDouble",
			column: &configpb.Column{ValueType: configpb.ValueType_VALUE_DOUBLE, Name: "testCol", MetricType: configpb.MetricType_METRIC_CUMULATIVE},
			val:    proto.Float64(123.23),
			runningSum: map[timeSeriesKey]prevVal{
				newTimeSeriesKey("workload.googleapis.com/oracle/testQuery/testCol", "abc:def"): {val: float64(123.23), startTime: &tspb.Timestamp{Seconds: 0}},
			},
			want:       newDefaultCumulativeMetric(0, 123),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/testQuery/testCol", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_DoubleValue{DoubleValue: 246.46}},
		},
		{
			name:   "IntWithNameOverride",
			column: &configpb.Column{ValueType: configpb.ValueType_VALUE_INT64, Name: "testCol", MetricType: configpb.MetricType_METRIC_CUMULATIVE, NameOverride: "override/path"},
			val:    proto.Int64(123),
			runningSum: map[timeSeriesKey]prevVal{
				newTimeSeriesKey("workload.googleapis.com/oracle/override/path", "abc:def"): {val: int64(123), startTime: &tspb.Timestamp{Seconds: 0}},
			},
			want:       newDefaultCumulativeMetric(0, 123),
			wantMetric: &mpb.Metric{Type: "workload.googleapis.com/oracle/override/path", Labels: map[string]string{"abc": "def"}},
			wantValue:  &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 246}},
		},
		{
			name:   "Fails",
			column: &configpb.Column{ValueType: configpb.ValueType_VALUE_STRING, Name: "testCol"},
			val:    proto.String("test"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.want != nil {
				test.want.Metric = test.wantMetric
				test.want.Points[0].Value = test.wantValue
			}
			opts := queryOptions{
				query:       &configpb.Query{Name: "testQuery"},
				serviceName: "testSID",
				collector:   &defaultCollector,
				runningSum:  test.runningSum,
			}
			got, _ := createCumulativeMetric(t.Context(), test.column, test.val, map[string]string{"abc": "def"}, opts, defaultTimestamp)
			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("createCumulativeMetric(%#v) unexpected diff: (-want +got):\n%s", test.column, diff)
			}
		})
	}
}

func TestPrepareTimeSeriesKey(t *testing.T) {
	tests := []struct {
		name         string
		metricType   string
		metricKind   string
		metricLabels map[string]string
		want         timeSeriesKey
	}{
		{
			name:         "PrepareKey",
			metricType:   "workload.googleapis.com/oracle/testQuery/testCol",
			metricKind:   mpb.MetricDescriptor_CUMULATIVE.String(),
			metricLabels: map[string]string{"sample": "labels", "abc": "def"},
			want: timeSeriesKey{
				MetricKind:   mpb.MetricDescriptor_CUMULATIVE.String(),
				MetricType:   "workload.googleapis.com/oracle/testQuery/testCol",
				MetricLabels: "abc:def,sample:labels",
			},
		},
		{
			name:         "PrepareKeyWithDifferentOrderLabels",
			metricType:   "workload.googleapis.com/oracle/testQuery/testCol",
			metricKind:   mpb.MetricDescriptor_CUMULATIVE.String(),
			metricLabels: map[string]string{"abc": "def", "sample": "labels"},
			want: timeSeriesKey{
				MetricKind:   mpb.MetricDescriptor_CUMULATIVE.String(),
				MetricType:   "workload.googleapis.com/oracle/testQuery/testCol",
				MetricLabels: "abc:def,sample:labels",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := prepareKey(test.metricType, test.metricKind, test.metricLabels)
			if got != test.want {
				t.Errorf("prepareKey() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestConvertCloudProperties(t *testing.T) {
	cp := &configpb.CloudProperties{
		ProjectId:        "project-id",
		InstanceId:       "instance-id",
		Zone:             "zone",
		InstanceName:     "instance-name",
		Image:            "image",
		NumericProjectId: "1234567890",
		Region:           "region",
	}

	want := &metadataserver.CloudProperties{
		ProjectID:        "project-id",
		InstanceID:       "instance-id",
		Zone:             "zone",
		InstanceName:     "instance-name",
		Image:            "image",
		NumericProjectID: "1234567890",
		Region:           "region",
	}

	got := convertCloudProperties(cp)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("convertCloudProperties(%v) returned diff (-want +got):\n%s", cp, diff)
	}
}

func TestIsQueryAllowedForRole(t *testing.T) {
	testCases := []struct {
		name      string
		queryRole configpb.Query_DatabaseRole
		role      string
		want      bool
	}{
		{
			name:      "Primary",
			queryRole: configpb.Query_PRIMARY,
			role:      "PRIMARY",
			want:      true,
		},
		{
			name:      "Physical Standby",
			queryRole: configpb.Query_STANDBY,
			role:      "PHYSICAL STANDBY",
			want:      true,
		},
		{
			name:      "Logical Standby",
			queryRole: configpb.Query_STANDBY,
			role:      "LOGICAL STANDBY",
			want:      true,
		},
		{
			name:      "Snapshot Standby",
			queryRole: configpb.Query_STANDBY,
			role:      "SNAPSHOT STANDBY",
			want:      true,
		},
		{
			name:      "Unspecified",
			queryRole: configpb.Query_UNSPECIFIED,
			role:      "PRIMARY",
			want:      false,
		},
		{
			name:      "Primary query on standby database",
			queryRole: configpb.Query_PRIMARY,
			role:      "PHYSICAL STANDBY",
			want:      false,
		},
		{
			name:      "Standby query on primary database",
			queryRole: configpb.Query_STANDBY,
			role:      "PRIMARY",
			want:      false,
		},
		{
			name:      "Both on primary database",
			queryRole: configpb.Query_BOTH,
			role:      "PRIMARY",
			want:      true,
		},
		{
			name:      "Both on standby database",
			queryRole: configpb.Query_BOTH,
			role:      "PHYSICAL STANDBY",
			want:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			query := &configpb.Query{DatabaseRole: tc.queryRole}
			if got := isQueryAllowedForRole(query, tc.role); got != tc.want {
				t.Errorf("isQueryAllowedForRole(%v, %v) = %v, want %v", query, tc.role, got, tc.want)
			}
		})
	}
}

func TestDisabledQuery(t *testing.T) {
	query := &configpb.Query{
		DatabaseRole: configpb.Query_BOTH,
		Disabled:     proto.Bool(true),
	}
	role := "PHYSICAL STANDBY"
	want := false
	if got := isQueryAllowedForRole(query, role); got != want {
		t.Errorf("isQueryAllowedForRole(%v, %v) = %v, want %v", query, role, got, want)
	}
}

// setupSQLiteDB creates an in-memory database suitable for testing oraclemetrics functionality
func setupSQLiteDB(t *testing.T) (*sql.DB, error) {
	t.Helper()
	seedSQLStatements := []string{
		// v$database table
		`CREATE TABLE "v$database" (
				dbid TEXT PRIMARY KEY,
				db_unique_name TEXT,
				database_role TEXT
			)`,
		`INSERT INTO "v$database" (dbid, db_unique_name, database_role) VALUES ('1', 'test_db_unique_name', 'PRIMARY')`,

		// v$pdbs table
		`CREATE TABLE "v$pdbs" (
				id TEXT PRIMARY KEY,
				name TEXT
			)`,
		`INSERT INTO "v$pdbs" (id, name) VALUES ('1', 'test_pdb_name')`,

		// DUAL table
		`CREATE TABLE DUAL (DUMMY TEXT PRIMARY KEY)`,
		`INSERT INTO DUAL (DUMMY) VALUES ('X')`,
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return nil, fmt.Errorf("cannot create a sqlite testing database")
	}
	for _, s := range seedSQLStatements {
		if _, err := db.Exec(s); err != nil {
			return nil, fmt.Errorf("error executing sql statement: %v\nSQL: %s", err, s)
		}
	}
	return db, nil
}

func TestFetchDatabaseInfo(t *testing.T) {
	want := &databaseInfo{
		DBID:         "1",
		DBUniqueName: "test_db_unique_name",
		DatabaseRole: "PRIMARY",
		PdbName:      "test_pdb_name",
	}
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	got, err := fetchDatabaseInfo(t.Context(), db)
	if err != nil {
		t.Errorf("fetchDatabaseInfo() returned an unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("fetchDatabaseInfo() returned an unexpected diff (-want +got): %v", diff)
	}
}

func TestSendDefaultMetricsToCloudMonitoring(t *testing.T) {
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	tests := []struct {
		name                string
		OracleConfiguration *configpb.OracleConfiguration
		connections         map[string]*sql.DB
		failCount           map[string]int
		authError           map[string]bool
		want                []*mrpb.TimeSeries
	}{
		{
			name: "Success",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			failCount: map[string]int{},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name: "testQuery",
							Columns: []*configpb.Column{
								&configpb.Column{
									ValueType:    configpb.ValueType_VALUE_INT64,
									Name:         "testCol",
									MetricType:   configpb.MetricType_METRIC_GAUGE,
									NameOverride: "test_col",
								},
							},
							Sql:          "SELECT 1",
							DatabaseRole: configpb.Query_PRIMARY,
							Disabled:     proto.Bool(false),
						},
					},
					Enabled:             proto.Bool(true),
					MaxExecutionThreads: 1,
					QueryTimeout:        &dpb.Duration{Seconds: 10},
				},
			},
			want: []*mrpb.TimeSeries{
				{
					Metric: &mpb.Metric{
						Type:   "workload.googleapis.com/oracle/test_col",
						Labels: map[string]string{"dbid": "1", "db_unique_name": "test_db_unique_name", "pdb_name": "test_pdb_name"},
					},
					Resource: &mrespb.MonitoredResource{
						Type: "gce_instance",
						Labels: map[string]string{
							"project_id":  "test_project_id",
							"instance_id": "test_instance_id",
							"zone":        "test_zone",
						},
					},
					Points: []*mrpb.Point{
						{
							Interval: &cpb.TimeInterval{
								StartTime: &tspb.Timestamp{Seconds: 1724194800},
								EndTime:   &tspb.Timestamp{Seconds: 1724194800},
							},
							Value: &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 1}},
						},
					},
					MetricKind: mpb.MetricDescriptor_GAUGE,
				},
			},
		},
		{
			name: "Non-primary database",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			failCount: map[string]int{},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name:         "testQuery",
							DatabaseRole: configpb.Query_STANDBY,
							Disabled:     proto.Bool(false),
						},
					},
					Enabled: proto.Bool(true),
				},
			},
			want: []*mrpb.TimeSeries{},
		},
		{
			name: "Query disabled",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name:     "testQuery",
							Disabled: proto.Bool(true),
						},
					},
					Enabled: proto.Bool(true),
				},
			},
			want: []*mrpb.TimeSeries{},
		},
		{
			name: "Invalid query",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			failCount: map[string]int{},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name:     "testQuery",
							Sql:      "invalid query",
							Disabled: proto.Bool(false),
						},
					},
					Enabled:             proto.Bool(true),
					MaxExecutionThreads: 1,
					QueryTimeout:        &dpb.Duration{Seconds: 10},
				},
			},
			want: []*mrpb.TimeSeries{},
		},
		{
			name: "Retries after 3 consecutive non-auth failures",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			failCount: map[string]int{"test_service_name:testQuery": 3},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name: "testQuery",
							Columns: []*configpb.Column{
								&configpb.Column{
									ValueType:    configpb.ValueType_VALUE_INT64,
									Name:         "testCol",
									MetricType:   configpb.MetricType_METRIC_GAUGE,
									NameOverride: "test_col",
								},
							},
							Sql:          "SELECT 1",
							DatabaseRole: configpb.Query_PRIMARY,
							Disabled:     proto.Bool(false),
						},
					},
					Enabled:             proto.Bool(true),
					MaxExecutionThreads: 1,
					QueryTimeout:        &dpb.Duration{Seconds: 10},
				},
			},
			want: []*mrpb.TimeSeries{
				{
					Metric: &mpb.Metric{
						Type:   "workload.googleapis.com/oracle/test_col",
						Labels: map[string]string{"dbid": "1", "db_unique_name": "test_db_unique_name", "pdb_name": "test_pdb_name"},
					},
					Resource: &mrespb.MonitoredResource{
						Type: "gce_instance",
						Labels: map[string]string{
							"project_id":  "test_project_id",
							"instance_id": "test_instance_id",
							"zone":        "test_zone",
						},
					},
					Points: []*mrpb.Point{
						{
							Interval: &cpb.TimeInterval{
								StartTime: &tspb.Timestamp{Seconds: 1724194800},
								EndTime:   &tspb.Timestamp{Seconds: 1724194800},
							},
							Value: &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 1}},
						},
					},
					MetricKind: mpb.MetricDescriptor_GAUGE,
				},
			},
		},
		{
			name: "Skips query on authentication error",
			connections: map[string]*sql.DB{
				"test_service_name": db,
			},
			authError: map[string]bool{"test_service_name": true},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name: "testQuery",
							Columns: []*configpb.Column{
								&configpb.Column{
									ValueType:    configpb.ValueType_VALUE_INT64,
									Name:         "testCol",
									MetricType:   configpb.MetricType_METRIC_GAUGE,
									NameOverride: "test_col",
								},
							},
							Sql:          "SELECT 1",
							DatabaseRole: configpb.Query_PRIMARY,
							Disabled:     proto.Bool(false),
						},
					},
					Enabled:             proto.Bool(true),
					MaxExecutionThreads: 1,
					QueryTimeout:        &dpb.Duration{Seconds: 10},
				},
			},
			want: []*mrpb.TimeSeries{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			collector := &MetricCollector{
				Config: &configpb.Configuration{
					CloudProperties: &configpb.CloudProperties{
						ProjectId:        "test_project_id",
						InstanceId:       "test_instance_id",
						Zone:             "test_zone",
						InstanceName:     "test_instance_name",
						Image:            "test_image",
						NumericProjectId: "1234567890",
						Region:           "test_region",
					},
					OracleConfiguration: tc.OracleConfiguration,
				},
				TimeSeriesCreator: &cmfake.TimeSeriesCreator{},
				failCount:         tc.failCount,
				authError:         tc.authError,
				skipMsgLogged:     map[string]bool{},
				connections:       tc.connections,
			}

			got := collector.SendDefaultMetricsToCloudMonitoring(t.Context())

			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreFields(&mrpb.Point{}, "interval")); diff != "" {
				t.Errorf("SendDefaultMetricsToCloudMonitoring() returned an unexpected diff (-want +got): %v", diff)
			}
		})
	}
}

func TestIsAuthError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "NilError",
			err:  nil,
			want: false,
		},
		{
			name: "NonAuthError",
			err:  errors.New("ORA-00942: table or view does not exist"),
			want: false,
		},
		{
			name: "InvalidUsernameOrPasswordPadded",
			err:  errors.New("ORA-01017: invalid username/password; logon denied"),
			want: true,
		},
		{
			name: "InvalidUsernameOrPasswordUnpadded",
			err:  errors.New("ORA-1017"),
			want: true,
		},
		{
			name: "NullPassword",
			err:  errors.New("ORA-01005: null password given; logon denied"),
			want: true,
		},
		{
			name: "LacksCreateSessionPrivilege",
			err:  errors.New("ORA-01045: user lacks CREATE SESSION privilege; logon denied"),
			want: true,
		},
		{
			name: "AccountLocked",
			err:  errors.New("ORA-28000: the account is locked"),
			want: true,
		},
		{
			name: "PasswordExpired",
			err:  errors.New("ORA-28001: the password has expired"),
			want: true,
		},
		{
			name: "AuthProtocolInternalError",
			err:  errors.New("ORA-28041: authentication protocol internal error"),
			want: true,
		},
		{
			name: "LowercaseCode",
			err:  errors.New("ora-1017: invalid username/password; logon denied"),
			want: true,
		},
		{
			name: "WrappedError",
			err:  fmt.Errorf("executing query: %w", errors.New("ORA-01017: invalid username/password; logon denied")),
			want: true,
		},
		{
			name: "StandbyMediaRecoveryInProgress",
			err:  errors.New("ORA-10456: cannot open standby database; media recovery session may be in progress"),
			want: false,
		},
		{
			name: "StandbyRequiresRecovery",
			err:  errors.New("ORA-10458: standby database requires recovery"),
			want: false,
		},
		{
			name: "FiveDigitCodeWithAuthPrefix",
			err:  errors.New("ORA-10170"),
			want: false,
		},
		{
			name: "LongerCodeWithAuthPrefix",
			err:  errors.New("ORA-280001"),
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isAuthError(tc.err); got != tc.want {
				t.Errorf("isAuthError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestShouldSkipService(t *testing.T) {
	tests := []struct {
		name        string
		serviceName string
		authError   map[string]bool
		authRetryAt map[string]time.Time
		want        bool
	}{
		{
			name:        "Skip service on auth error",
			serviceName: "test",
			authError:   map[string]bool{"test": true},
			want:        true,
		},
		{
			name:        "Do not skip service without auth error",
			serviceName: "test",
			authError:   map[string]bool{},
			want:        false,
		},
		{
			name:        "Do not skip service when another service has auth error",
			serviceName: "test",
			authError:   map[string]bool{"other": true},
			want:        false,
		},
		{
			name:        "Skip service before retry is due",
			serviceName: "test",
			authError:   map[string]bool{"test": true},
			authRetryAt: map[string]time.Time{"test": time.Now().Add(time.Minute)},
			want:        true,
		},
		{
			name:        "Do not skip service when retry is due",
			serviceName: "test",
			authError:   map[string]bool{"test": true},
			authRetryAt: map[string]time.Time{"test": time.Now().Add(-time.Minute)},
			want:        false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			skipMsgLogged := map[string]bool{}
			c := &MetricCollector{
				authError:     tc.authError,
				authRetryAt:   tc.authRetryAt,
				skipMsgLogged: skipMsgLogged,
			}

			got := c.shouldSkipService(ctx, tc.serviceName)

			if got != tc.want {
				t.Errorf("shouldSkipService(%q) = %v, want %v", tc.serviceName, got, tc.want)
			}
			if got != skipMsgLogged[tc.serviceName] {
				t.Errorf("shouldSkipService(%q) skipMsgLogged = %v, want %v", tc.serviceName, skipMsgLogged[tc.serviceName], got)
			}
		})
	}
}

func TestShouldSkipServiceAllowsSingleRetry(t *testing.T) {
	ctx := t.Context()
	c := &MetricCollector{
		authError:   map[string]bool{"test": true},
		authRetryAt: map[string]time.Time{"test": time.Now().Add(-time.Minute)},
	}

	if c.shouldSkipService(ctx, "test") {
		t.Errorf("shouldSkipService() = true when retry is due, want false")
	}
	if !c.shouldSkipService(ctx, "test") {
		t.Errorf("shouldSkipService() = false right after a retry was allowed, want true")
	}
	if got := c.authRetryAt["test"]; !got.After(time.Now()) {
		t.Errorf("authRetryAt = %v, want a time in the future", got)
	}
}

func TestRecordAuthError(t *testing.T) {
	tests := []struct {
		name             string
		initialAuthError bool
		initialRetryAt   bool
		err              error
		wantRetryAt      bool
	}{
		{
			name:        "Account locked schedules a retry",
			err:         errors.New("ORA-28000: the account is locked"),
			wantRetryAt: true,
		},
		{
			name:        "Missing CREATE SESSION schedules a retry",
			err:         errors.New("ORA-01045: user lacks create session privilege; logon denied"),
			wantRetryAt: true,
		},
		{
			name:        "Invalid password disables until restart",
			err:         errors.New("ORA-01017: invalid username/password; logon denied"),
			wantRetryAt: false,
		},
		{
			name:             "Retryable error after retryable error schedules a retry",
			initialAuthError: true,
			initialRetryAt:   true,
			err:              errors.New("ORA-28000: the account is locked"),
			wantRetryAt:      true,
		},
		{
			name:             "Permanent error after retryable error disables until restart",
			initialAuthError: true,
			initialRetryAt:   true,
			err:              errors.New("ORA-01017: invalid username/password; logon denied"),
			wantRetryAt:      false,
		},
		{
			name:             "Retryable error after permanent error stays disabled until restart",
			initialAuthError: true,
			err:              errors.New("ORA-28000: the account is locked"),
			wantRetryAt:      false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &MetricCollector{
				authError:   map[string]bool{"test": tc.initialAuthError},
				authRetryAt: map[string]time.Time{},
			}
			if tc.initialRetryAt {
				c.authRetryAt["test"] = time.Now().Add(-time.Minute)
			}

			if !c.recordAuthError(t.Context(), "test", tc.err) {
				t.Fatalf("recordAuthError(%v) = false, want true", tc.err)
			}
			if !c.authError["test"] {
				t.Errorf("authError[%q] = false, want true", "test")
			}
			retryAt, gotRetryAt := c.authRetryAt["test"]
			if gotRetryAt != tc.wantRetryAt {
				t.Errorf("authRetryAt[%q] present = %v, want %v", "test", gotRetryAt, tc.wantRetryAt)
			}
			if gotRetryAt && !retryAt.After(time.Now()) {
				t.Errorf("authRetryAt[%q] = %v, want a time in the future", "test", retryAt)
			}
		})
	}
}

func TestHealthCheckRetryClearsAuthError(t *testing.T) {
	ctx := t.Context()
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()
	c := &MetricCollector{
		connections:   map[string]*sql.DB{"test": db},
		authError:     map[string]bool{"test": true},
		authRetryAt:   map[string]time.Time{"test": time.Now().Add(-time.Minute)},
		skipMsgLogged: map[string]bool{"test": true},
	}

	got := c.checkDatabaseHealth(ctx)

	if got["test"].Status != Healthy {
		t.Errorf("checkDatabaseHealth()[%q].Status = %v, want %v", "test", got["test"].Status, Healthy)
	}
	if c.hasAuthError("test") || c.shouldSkipService(ctx, "test") {
		t.Errorf("service still disabled after a successful retry, want re-enabled")
	}
	if _, ok := c.authRetryAt["test"]; ok {
		t.Errorf("authRetryAt[%q] present after a successful retry, want absent", "test")
	}
}

func TestExecuteQueryAndSendMetrics(t *testing.T) {
	tests := []struct {
		name              string
		initialFailCount  int
		timeSeriesCreator *cmfake.TimeSeriesCreator
		query             *configpb.Query
		want              []*mrpb.TimeSeries
		initialAuthError  bool
		wantFailCount     int
		wantAuthError     bool
	}{
		{
			name:              "Success resets failCount",
			initialFailCount:  5,
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			query: &configpb.Query{
				Name: "testQuery",
				Columns: []*configpb.Column{
					&configpb.Column{
						ValueType:    configpb.ValueType_VALUE_INT64,
						Name:         "testCol",
						MetricType:   configpb.MetricType_METRIC_GAUGE,
						NameOverride: "test_col",
					},
				},
				Sql:          "SELECT 1",
				DatabaseRole: configpb.Query_PRIMARY,
				Disabled:     proto.Bool(false),
			},
			want: []*mrpb.TimeSeries{
				{
					Metric: &mpb.Metric{
						Type:   "workload.googleapis.com/oracle/test_col",
						Labels: map[string]string{"dbid": "1", "db_unique_name": "test_db_unique_name", "pdb_name": "test_pdb_name"},
					},
					Resource: &mrespb.MonitoredResource{
						Type: "gce_instance",
						Labels: map[string]string{
							"project_id":  "test_project_id",
							"instance_id": "test_instance_id",
							"zone":        "test_zone",
						},
					},
					Points: []*mrpb.Point{
						{
							Interval: &cpb.TimeInterval{
								StartTime: &tspb.Timestamp{Seconds: 1724194800},
								EndTime:   &tspb.Timestamp{Seconds: 1724194800},
							},
							Value: &cpb.TypedValue{Value: &cpb.TypedValue_Int64Value{Int64Value: 1}},
						},
					},
					MetricKind: mpb.MetricDescriptor_GAUGE,
				},
			},
			wantFailCount: 0,
			wantAuthError: false,
		},
		{
			name:              "Invalid query increments failCount without setting authError",
			initialFailCount:  3,
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			query: &configpb.Query{
				Name: "testQuery",
				Columns: []*configpb.Column{
					&configpb.Column{
						ValueType:    configpb.ValueType_VALUE_INT64,
						Name:         "testCol",
						MetricType:   configpb.MetricType_METRIC_GAUGE,
						NameOverride: "test_col",
					},
				},
				Sql:          "invalid query",
				DatabaseRole: configpb.Query_PRIMARY,
				Disabled:     proto.Bool(false),
			},
			wantFailCount: 4,
			wantAuthError: false,
		},
		{
			name:              "Cloud Monitoring SendTimeSeries failure does not increment query failCount",
			initialFailCount:  2,
			timeSeriesCreator: &cmfake.TimeSeriesCreator{Err: errors.New("code = Canceled desc = CANCELLED")},
			query: &configpb.Query{
				Name: "testQuery",
				Columns: []*configpb.Column{
					&configpb.Column{
						ValueType:    configpb.ValueType_VALUE_INT64,
						Name:         "testCol",
						MetricType:   configpb.MetricType_METRIC_GAUGE,
						NameOverride: "test_col",
					},
				},
				Sql:          "SELECT 1",
				DatabaseRole: configpb.Query_PRIMARY,
				Disabled:     proto.Bool(false),
			},
			want:          nil,
			wantFailCount: 0,
			wantAuthError: false,
		},
		{
			name:              "Mid-iteration row error increments failCount and sends no metrics",
			initialFailCount:  2,
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			query: &configpb.Query{
				Name: "testQuery",
				Columns: []*configpb.Column{
					&configpb.Column{
						ValueType:    configpb.ValueType_VALUE_INT64,
						Name:         "testCol",
						MetricType:   configpb.MetricType_METRIC_GAUGE,
						NameOverride: "test_col",
					},
				},
				// The first row succeeds; abs() of the minimum int64 fails with "integer overflow" while
				// stepping to the second row, which is only surfaced via rows.Err().
				Sql:          "SELECT abs(column1) FROM (VALUES (1), (-9223372036854775807 - 1))",
				DatabaseRole: configpb.Query_PRIMARY,
				Disabled:     proto.Bool(false),
			},
			want:          nil,
			wantFailCount: 3,
			wantAuthError: false,
		},
		{
			name:              "Existing service auth error skips query",
			initialFailCount:  1,
			initialAuthError:  true,
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			query: &configpb.Query{
				Name: "testQuery",
				Columns: []*configpb.Column{
					&configpb.Column{
						ValueType:    configpb.ValueType_VALUE_INT64,
						Name:         "testCol",
						MetricType:   configpb.MetricType_METRIC_GAUGE,
						NameOverride: "test_col",
					},
				},
				Sql:          "SELECT 1",
				DatabaseRole: configpb.Query_PRIMARY,
				Disabled:     proto.Bool(false),
			},
			want:          nil,
			wantFailCount: 1,
			wantAuthError: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db, err := setupSQLiteDB(t)
			if err != nil {
				t.Fatalf("Failed to setup testing SQLite DB: %v", err)
			}
			defer db.Close()

			key := "test_service_name:testQuery"
			failCount := map[string]int{}
			if tc.initialFailCount > 0 {
				failCount[key] = tc.initialFailCount
			}

			collector := &MetricCollector{
				failCount:     failCount,
				authError:     map[string]bool{"test_service_name": tc.initialAuthError},
				skipMsgLogged: map[string]bool{},
				BackOffs:      cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
				Config: &configpb.Configuration{
					CloudProperties: &configpb.CloudProperties{
						ProjectId:        "test_project_id",
						InstanceId:       "test_instance_id",
						Zone:             "test_zone",
						InstanceName:     "test_instance_name",
						Image:            "test_image",
						NumericProjectId: "1234567890",
						Region:           "test_region",
					},
				},
				TimeSeriesCreator: tc.timeSeriesCreator,
			}

			opts := queryOptions{
				db:            db,
				query:         tc.query,
				timeout:       10,
				collector:     collector,
				runningSum:    make(map[timeSeriesKey]prevVal),
				serviceName:   "test_service_name",
				defaultLabels: map[string]string{"dbid": "1", "db_unique_name": "test_db_unique_name", "pdb_name": "test_pdb_name"},
			}

			got := executeQueryAndSendMetrics(t.Context(), opts)

			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreFields(&mrpb.Point{}, "interval")); diff != "" {
				t.Errorf("executeQueryAndSendMetrics() returned an unexpected diff (-want +got): %v", diff)
			}
			if collector.failCount[key] != tc.wantFailCount {
				t.Errorf("collector.failCount[%q] = %d, want %d", key, collector.failCount[key], tc.wantFailCount)
			}
			if collector.authError["test_service_name"] != tc.wantAuthError {
				t.Errorf("collector.authError[%q] = %v, want %v", "test_service_name", collector.authError["test_service_name"], tc.wantAuthError)
			}
		})
	}
}

func TestRecordQueryFailureAuthError(t *testing.T) {
	ctx := t.Context()
	collector := &MetricCollector{}

	count, isAuth := collector.recordQueryFailure(ctx, "orcl", "testQuery", errors.New("ORA-01017: invalid username/password; logon denied"))
	if count != 1 || !isAuth {
		t.Errorf("recordQueryFailure() = (%d, %v), want (1, true)", count, isAuth)
	}
	if !collector.shouldSkipService(ctx, "orcl") {
		t.Errorf("shouldSkipService() = false after auth error, want true")
	}
}

func TestRecordQueryFailureNonAuthError(t *testing.T) {
	ctx := t.Context()
	collector := &MetricCollector{}

	count, isAuth := collector.recordQueryFailure(ctx, "orcl", "testQuery", errors.New("ORA-00942: table or view does not exist"))
	if count != 1 || isAuth {
		t.Errorf("recordQueryFailure() = (%d, %v), want (1, false)", count, isAuth)
	}
	if collector.hasAuthError("orcl") {
		t.Errorf("hasAuthError() = true after non-auth error, want false")
	}
}

func TestHandleQueryFailureNonAuthKeepsRetrying(t *testing.T) {
	ctx := t.Context()
	collector := &MetricCollector{}
	key := "orcl:testQuery"
	err := errors.New("ORA-00942: table or view does not exist")

	// Failures past maxReportedQueryFailures are still counted (only their logging is suppressed)
	// and never disable the service.
	for i := 1; i <= maxReportedQueryFailures+2; i++ {
		collector.handleQueryFailure(ctx, "Failed to execute query", "orcl", "testQuery", err)
		if collector.failCount[key] != i {
			t.Errorf("after %d failures, failCount[%q] = %d, want %d", i, key, collector.failCount[key], i)
		}
	}
	if collector.hasAuthError("orcl") {
		t.Errorf("hasAuthError() = true after non-auth failures, want false")
	}

	collector.resetQueryFailure(ctx, "orcl", "testQuery")
	if got, ok := collector.failCount[key]; ok {
		t.Errorf("after resetQueryFailure(), failCount[%q] = %d, want absent", key, got)
	}
}

// newAuthTestCollector returns a collector with one query for a single service backed by db.
func newAuthTestCollector(db *sql.DB) *MetricCollector {
	return &MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId:  "test_project_id",
				InstanceId: "test_instance_id",
				Zone:       "test_zone",
			},
			OracleConfiguration: &configpb.OracleConfiguration{
				OracleMetrics: &configpb.OracleMetrics{
					Queries: []*configpb.Query{
						&configpb.Query{
							Name: "testQuery",
							Columns: []*configpb.Column{
								&configpb.Column{
									ValueType:    configpb.ValueType_VALUE_INT64,
									Name:         "testCol",
									MetricType:   configpb.MetricType_METRIC_GAUGE,
									NameOverride: "test_col",
								},
							},
							Sql:          "SELECT 1",
							DatabaseRole: configpb.Query_PRIMARY,
							Disabled:     proto.Bool(false),
						},
					},
					MaxExecutionThreads: 1,
					QueryTimeout:        &dpb.Duration{Seconds: 10},
				},
			},
		},
		TimeSeriesCreator: &cmfake.TimeSeriesCreator{},
		connections:       map[string]*sql.DB{"test_service_name": db},
	}
}

func TestAuthErrorSkipsAllQueriesForService(t *testing.T) {
	ctx := t.Context()
	// A healthy DB: without the auth error, the health check would report healthy and the
	// default metrics would be collected, so empty/unhealthy results prove the service was skipped.
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()
	collector := newAuthTestCollector(db)

	// Simulate an auth error from a query on this service.
	collector.recordQueryFailure(ctx, "test_service_name", "otherQuery", errors.New("ORA-01017: invalid username/password; logon denied"))

	health := collector.SendHealthMetricsToCloudMonitoring(ctx)
	if len(health) != 1 || len(health[0].GetPoints()) != 1 || health[0].GetPoints()[0].GetValue().GetBoolValue() {
		t.Errorf("SendHealthMetricsToCloudMonitoring() = %v, want a single unhealthy time series", health)
	}

	if got := collector.SendDefaultMetricsToCloudMonitoring(ctx); len(got) != 0 {
		t.Errorf("SendDefaultMetricsToCloudMonitoring() = %v, want empty", got)
	}
}

// authFailConnector fails every login with err and counts the attempts.
type authFailConnector struct {
	err    error
	logins atomic.Int32
}

func (c *authFailConnector) Connect(context.Context) (driver.Conn, error) {
	c.logins.Add(1)
	return nil, c.err
}

func (c *authFailConnector) Driver() driver.Driver { return authFailDriver{c.err} }

type authFailDriver struct{ err error }

func (d authFailDriver) Open(string) (driver.Conn, error) { return nil, d.err }

func TestLoginAuthErrorStopsFurtherLogins(t *testing.T) {
	// database/sql only retries driver.ErrBadConn, so each detection costs exactly one login.
	tests := []struct {
		name string
		// detect runs the first collection step, which should hit and record the auth error.
		detect func(ctx context.Context, c *MetricCollector)
	}{
		{
			name:   "Detected by health check",
			detect: func(ctx context.Context, c *MetricCollector) { c.SendHealthMetricsToCloudMonitoring(ctx) },
		},
		{
			name:   "Detected by fetchDatabaseInfo",
			detect: func(ctx context.Context, c *MetricCollector) { c.SendDefaultMetricsToCloudMonitoring(ctx) },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			connector := &authFailConnector{err: errors.New("ORA-01017: invalid username/password; logon denied")}
			db := sql.OpenDB(connector)
			defer db.Close()
			collector := newAuthTestCollector(db)

			tc.detect(ctx, collector)
			if !collector.hasAuthError("test_service_name") {
				t.Fatalf("hasAuthError() = false after login auth error, want true")
			}
			if got := connector.logins.Load(); got != 1 {
				t.Errorf("login attempts before auth error was recorded = %d, want 1", got)
			}

			collector.SendHealthMetricsToCloudMonitoring(ctx)
			collector.SendDefaultMetricsToCloudMonitoring(ctx)
			if got := connector.logins.Load(); got != 1 {
				t.Errorf("login attempts after auth error = %d, want 1 (no further logins)", got)
			}
		})
	}
}

func TestCreateHealthMetrics(t *testing.T) {
	statusData := map[string]*ServiceHealth{
		"service_name1": &ServiceHealth{Status: Healthy},
		"service_name2": &ServiceHealth{Status: Unhealthy},
	}
	cfg := &configpb.Configuration{
		CloudProperties: &configpb.CloudProperties{
			ProjectId:  "project-id",
			InstanceId: "instance-id",
			Zone:       "zone",
		},
	}

	want := []*mrpb.TimeSeries{
		{
			Metric: &mpb.Metric{
				Type:   metricURL + "/health",
				Labels: map[string]string{"service_name": "service_name1"},
			},
			Resource: &mrespb.MonitoredResource{
				Type: "gce_instance",
				Labels: map[string]string{
					"project_id":  "project-id",
					"instance_id": "instance-id",
					"zone":        "zone",
				},
			},
			Points: []*mrpb.Point{
				{
					Interval: &cpb.TimeInterval{
						EndTime: tspb.Now(),
					},
					Value: &cpb.TypedValue{
						Value: &cpb.TypedValue_BoolValue{
							BoolValue: true,
						},
					},
				},
			},
		},
		{
			Metric: &mpb.Metric{
				Type:   metricURL + "/health",
				Labels: map[string]string{"service_name": "service_name2"},
			},
			Resource: &mrespb.MonitoredResource{
				Type: "gce_instance",
				Labels: map[string]string{
					"project_id":  "project-id",
					"instance_id": "instance-id",
					"zone":        "zone",
				},
			},
			Points: []*mrpb.Point{
				{
					Interval: &cpb.TimeInterval{
						EndTime: tspb.Now(),
					},
					Value: &cpb.TypedValue{
						Value: &cpb.TypedValue_BoolValue{
							BoolValue: false,
						},
					},
				},
			},
		},
	}

	got := createHealthMetrics(t.Context(), statusData, cfg)

	opts := []cmp.Option{
		protocmp.Transform(),
		protocmp.IgnoreFields(&mrpb.Point{}, "interval"),
		cmpopts.SortSlices(func(m1, m2 *mrpb.TimeSeries) bool { return m1.String() < m2.String() }),
	}
	if diff := cmp.Diff(want, got, opts...); diff != "" {
		t.Errorf("createHealthMetrics() returned diff (-want +got):\n%s", diff)
	}
}

func TestDatabaseHealth(t *testing.T) {
	healthyDB, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}

	unhealthyDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("cannot create a sqlite testing database")
	}

	// Each connection to ":memory:" is a separate database, so pin the pool to one connection.
	emptyDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("cannot create a sqlite testing database")
	}
	emptyDB.SetMaxOpenConns(1)
	if _, err := emptyDB.Exec(`CREATE TABLE DUAL (DUMMY TEXT PRIMARY KEY)`); err != nil {
		t.Fatalf("cannot create empty DUAL table: %v", err)
	}

	tests := []struct {
		name        string
		connections map[string]*sql.DB
		authError   map[string]bool
		want        map[string]*ServiceHealth
	}{
		{
			name: "Success",
			connections: map[string]*sql.DB{
				"service_name1": healthyDB,
			},
			want: map[string]*ServiceHealth{
				"service_name1": &ServiceHealth{
					Status: Healthy,
				},
			},
		},
		{
			name: "Failure",
			connections: map[string]*sql.DB{
				"service_name2": unhealthyDB,
			},
			want: map[string]*ServiceHealth{
				"service_name2": &ServiceHealth{
					Status:  Unhealthy,
					Message: "health query failed: no such table: dual",
				},
			},
		},
		{
			name: "No rows",
			connections: map[string]*sql.DB{
				"service_name3": emptyDB,
			},
			want: map[string]*ServiceHealth{
				"service_name3": &ServiceHealth{
					Status:  Unhealthy,
					Message: "health query failed: sql: no rows in result set",
				},
			},
		},
		{
			name: "Skipped on previous auth error",
			connections: map[string]*sql.DB{
				"service_name1": healthyDB,
			},
			authError: map[string]bool{"service_name1": true},
			want: map[string]*ServiceHealth{
				"service_name1": &ServiceHealth{
					Status:  Unhealthy,
					Message: "health check skipped due to a previous authentication error",
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &MetricCollector{connections: tc.connections, authError: tc.authError}
			got := c.checkDatabaseHealth(t.Context())

			opts := []cmp.Option{cmpopts.IgnoreFields(ServiceHealth{}, "LastChecked")}
			if diff := cmp.Diff(tc.want, got, opts...); diff != "" {
				t.Errorf("checkDatabaseHealth() returned diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSendHealthMetricsToCloudMonitoring(t *testing.T) {
	healthyDB, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}

	unhealthyDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("cannot create a sqlite testing database")
	}

	tests := []struct {
		name              string
		connections       map[string]*sql.DB
		timeSeriesCreator cloudmonitoring.TimeSeriesCreator
		want              []*mrpb.TimeSeries
	}{
		{
			name: "Healthy",
			connections: map[string]*sql.DB{
				"service_name1": healthyDB,
			},
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			want: []*mrpb.TimeSeries{
				{
					Metric: &mpb.Metric{
						Type:   metricURL + "/health",
						Labels: map[string]string{"service_name": "service_name1"},
					},
					Resource: &mrespb.MonitoredResource{
						Type: "gce_instance",
						Labels: map[string]string{
							"project_id":  "project-id",
							"instance_id": "instance-id",
							"zone":        "zone",
						},
					},
					Points: []*mrpb.Point{
						{
							Interval: &cpb.TimeInterval{
								EndTime: tspb.Now(),
							},
							Value: &cpb.TypedValue{
								Value: &cpb.TypedValue_BoolValue{
									BoolValue: true,
								},
							},
						},
					},
				},
			},
		},
		{
			name: "Unhealthy",
			connections: map[string]*sql.DB{
				"service_name2": unhealthyDB,
			},
			timeSeriesCreator: &cmfake.TimeSeriesCreator{},
			want: []*mrpb.TimeSeries{
				{
					Metric: &mpb.Metric{
						Type:   metricURL + "/health",
						Labels: map[string]string{"service_name": "service_name2"},
					},
					Resource: &mrespb.MonitoredResource{
						Type: "gce_instance",
						Labels: map[string]string{
							"project_id":  "project-id",
							"instance_id": "instance-id",
							"zone":        "zone",
						},
					},
					Points: []*mrpb.Point{
						{
							Interval: &cpb.TimeInterval{
								EndTime: tspb.Now(),
							},
							Value: &cpb.TypedValue{
								Value: &cpb.TypedValue_BoolValue{
									BoolValue: false,
								},
							},
						},
					},
				},
			},
		},
		{
			name: "SendError",
			connections: map[string]*sql.DB{
				"service_name1": healthyDB,
			},
			timeSeriesCreator: &cmfake.TimeSeriesCreator{Err: errors.New("send failed")},
			want:              nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			collector := &MetricCollector{
				Config: &configpb.Configuration{
					CloudProperties: &configpb.CloudProperties{
						ProjectId:  "project-id",
						InstanceId: "instance-id",
						Zone:       "zone",
					},
				},
				TimeSeriesCreator: tc.timeSeriesCreator,
				connections:       tc.connections,
			}

			got := collector.SendHealthMetricsToCloudMonitoring(t.Context())

			if diff := cmp.Diff(tc.want, got, protocmp.Transform(), protocmp.IgnoreFields(&mrpb.Point{}, "interval")); diff != "" {
				t.Errorf("SendHealthMetricsToCloudMonitoring() returned diff (-want +got):\n%s", diff)
			}
		})
	}
}

type deadlineRecordingTimeSeriesCreator struct {
	calls          int
	deadlines      []time.Time
	hasDeadline    bool
	blockFirstCall bool
	blockAllCalls  bool
	err            error
}

func (f *deadlineRecordingTimeSeriesCreator) CreateTimeSeries(ctx context.Context, _ *monitoringpb.CreateTimeSeriesRequest, _ ...gax.CallOption) error {
	f.calls++
	if d, ok := ctx.Deadline(); ok {
		f.hasDeadline = true
		f.deadlines = append(f.deadlines, d)
	}
	if f.blockAllCalls || (f.blockFirstCall && f.calls == 1) {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.err
}

func TestSendHealthMetricsToCloudMonitoringAppliesAttemptTimeout(t *testing.T) {
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	creator := &deadlineRecordingTimeSeriesCreator{}
	collector := &MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId:  "project-id",
				InstanceId: "instance-id",
				Zone:       "zone",
			},
		},
		TimeSeriesCreator: creator,
		BackOffs:          cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
		connections:       map[string]*sql.DB{"service_name1": db},
	}

	before := time.Now()
	got := collector.SendHealthMetricsToCloudMonitoring(t.Context())
	after := time.Now()

	if len(got) != 1 {
		t.Errorf("SendHealthMetricsToCloudMonitoring() returned %d time series, want 1", len(got))
	}
	if !creator.hasDeadline || len(creator.deadlines) != 1 {
		t.Fatalf("SendHealthMetricsToCloudMonitoring() recorded %d deadlines (hasDeadline=%v), want 1", len(creator.deadlines), creator.hasDeadline)
	}
	wantMin := before.Add(createTimeSeriesTimeout)
	wantMax := after.Add(createTimeSeriesTimeout)
	if creator.deadlines[0].Before(wantMin) || creator.deadlines[0].After(wantMax) {
		t.Errorf("SendHealthMetricsToCloudMonitoring() CreateTimeSeries deadline = %v, want in [%v, %v]", creator.deadlines[0], wantMin, wantMax)
	}
}

func TestSendHealthMetricsToCloudMonitoringEnforcesSendTimeout(t *testing.T) {
	origSendTimeout := sendTimeSeriesTimeout
	origAttemptTimeout := createTimeSeriesTimeout
	sendTimeSeriesTimeout = 50 * time.Millisecond
	createTimeSeriesTimeout = 15 * time.Millisecond
	t.Cleanup(func() {
		sendTimeSeriesTimeout = origSendTimeout
		createTimeSeriesTimeout = origAttemptTimeout
	})

	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	creator := &deadlineRecordingTimeSeriesCreator{blockAllCalls: true}
	collector := &MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId:  "project-id",
				InstanceId: "instance-id",
				Zone:       "zone",
			},
		},
		TimeSeriesCreator: creator,
		BackOffs:          cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
		connections:       map[string]*sql.DB{"service_name1": db},
	}

	if got := collector.SendHealthMetricsToCloudMonitoring(t.Context()); got != nil {
		t.Errorf("SendHealthMetricsToCloudMonitoring() = %v, want nil when sendTimeSeriesTimeout expires", got)
	}
	if creator.calls < 2 {
		t.Errorf("SendHealthMetricsToCloudMonitoring() made %d attempt(s), want >= 2 retries before overall timeout", creator.calls)
	}
}

func TestSendHealthMetricsToCloudMonitoringRetriesAfterStalledAttempt(t *testing.T) {
	origSendTimeout := sendTimeSeriesTimeout
	origAttemptTimeout := createTimeSeriesTimeout
	sendTimeSeriesTimeout = 200 * time.Millisecond
	createTimeSeriesTimeout = 20 * time.Millisecond
	t.Cleanup(func() {
		sendTimeSeriesTimeout = origSendTimeout
		createTimeSeriesTimeout = origAttemptTimeout
	})

	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	creator := &deadlineRecordingTimeSeriesCreator{blockFirstCall: true}
	collector := &MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId:  "project-id",
				InstanceId: "instance-id",
				Zone:       "zone",
			},
		},
		TimeSeriesCreator: creator,
		BackOffs:          cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
		connections:       map[string]*sql.DB{"service_name1": db},
	}

	got := collector.SendHealthMetricsToCloudMonitoring(t.Context())
	if len(got) != 1 {
		t.Errorf("SendHealthMetricsToCloudMonitoring() returned %d time series, want 1 after retry", len(got))
	}
	if creator.calls != 2 {
		t.Errorf("SendHealthMetricsToCloudMonitoring() made %d attempt(s), want 2", creator.calls)
	}
}

func TestSendTimeSeriesRetriesAfterStalledAttempt(t *testing.T) {
	origSendTimeout := sendTimeSeriesTimeout
	origAttemptTimeout := createTimeSeriesTimeout
	sendTimeSeriesTimeout = 200 * time.Millisecond
	createTimeSeriesTimeout = 20 * time.Millisecond
	t.Cleanup(func() {
		sendTimeSeriesTimeout = origSendTimeout
		createTimeSeriesTimeout = origAttemptTimeout
	})

	creator := &deadlineRecordingTimeSeriesCreator{blockFirstCall: true}
	collector := &MetricCollector{
		Config: &configpb.Configuration{
			CloudProperties: &configpb.CloudProperties{
				ProjectId: "project-id",
			},
		},
		TimeSeriesCreator: creator,
		BackOffs:          cloudmonitoring.NewBackOffIntervals(time.Millisecond, time.Millisecond),
	}

	ts := []*mrpb.TimeSeries{
		{
			Metric: &mpb.Metric{Type: metricURL + "/test"},
		},
	}
	sent, batches, err := collector.sendTimeSeries(t.Context(), ts)
	if err != nil {
		t.Fatalf("sendTimeSeries() returned unexpected error: %v", err)
	}
	if sent != 1 || batches != 1 {
		t.Errorf("sendTimeSeries() = (sent=%d, batches=%d), want (1, 1)", sent, batches)
	}
	if creator.calls != 2 {
		t.Errorf("sendTimeSeries() made %d attempt(s), want 2", creator.calls)
	}
}

func TestPingDB(t *testing.T) {
	db, err := setupSQLiteDB(t)
	if err != nil {
		t.Fatalf("Failed to setup testing SQLite DB: %v", err)
	}
	defer db.Close()

	tests := []struct {
		name       string
		config     *configpb.Configuration
		gceService gceInterface
		wantErr    bool
	}{
		{
			name: "ConnectionRefused",
			config: &configpb.Configuration{
				OracleConfiguration: &configpb.OracleConfiguration{
					OracleMetrics: &configpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Username:    "user",
								ServiceName: "orcl",
								Host:        "127.0.0.1",
								Port:        1521,
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project",
									SecretName: "my-secret",
								},
							},
						},
					},
				},
			},
			gceService: &gcefake.TestGCE{
				GetSecretResp: []string{"password"},
				GetSecretErr:  []error{nil},
			},
			wantErr: true,
		},
		{
			name: "SecretNotFound",
			config: &configpb.Configuration{
				OracleConfiguration: &configpb.OracleConfiguration{
					OracleMetrics: &configpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Username:    "user",
								ServiceName: "orcl",
								Host:        "localhost",
								Port:        1521,
								Secret: &configpb.SecretRef{
									ProjectId:  "my-project",
									SecretName: "my-secret",
								},
							},
						},
					},
				},
			},
			gceService: &gcefake.TestGCE{
				GetSecretResp: []string{""},
				GetSecretErr:  []error{errors.New("secret not found")},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := PingDB(t.Context(), tc.gceService, tc.config)
			if (err != nil) != tc.wantErr {
				t.Errorf("PingDB() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
