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

package configuration

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"go.uber.org/zap/zapcore"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/parametermanager"

	dpb "google.golang.org/protobuf/types/known/durationpb"
	cpb "github.com/GoogleCloudPlatform/workloadagent/protos/configuration"

	_ "embed"
)

var (
	defaultCloudProps = &cpb.CloudProperties{
		ProjectId:        "test-project",
		NumericProjectId: "123456789",
		InstanceId:       "test-instance",
		Zone:             "test-zone",
		InstanceName:     "test-instance-name",
		Image:            "test-image",
	}

	//go:embed testdata/default_oracle_queries.json
	testDefaultOracleQueriesContent []byte
)

func TestConfigFromFile(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		read    ReadConfigFile
		want    *cpb.Configuration
		wantErr bool
	}{
		{
			name: "FileReadError",
			read: func(p string) ([]byte, error) {
				return nil, cmpopts.AnyError
			},
			want:    nil,
			wantErr: true,
		},
		{
			name: "EmptyConfigFile",
			read: func(p string) ([]byte, error) {
				return nil, nil
			},
			want:    nil,
			wantErr: true,
		},
		{
			name: "Success",
			read: func(p string) ([]byte, error) {
				return []byte(`{"log_level": "INFO", "log_to_cloud": true, "common_discovery": {"enabled": true, "collection_frequency": "3600s"}}`), nil
			},
			want: &cpb.Configuration{
				LogLevel:   cpb.Configuration_INFO,
				LogToCloud: proto.Bool(true),
				CommonDiscovery: &cpb.CommonDiscovery{
					Enabled:             proto.Bool(true),
					CollectionFrequency: &dpb.Duration{Seconds: 3600},
				},
			},
			wantErr: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ConfigFromFile(test.path, test.read)
			gotErr := err != nil
			if gotErr != test.wantErr {
				t.Errorf("ConfigFromFile() returned error: %v, want error: %v", err, test.wantErr)
			}
			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("ConfigFromFile() returned diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	origFetchParameter := fetchParameter
	defer func() { fetchParameter = origFetchParameter }()
	defaultOracleQueriesContent = testDefaultOracleQueriesContent
	defaultCfg, err := defaultConfig(defaultCloudProps)
	if err != nil {
		t.Fatalf("Failed to get default config: %v", err)
	}

	tests := []struct {
		name       string
		path       string
		readFunc   ReadConfigFile
		want       *cpb.Configuration
		wantErr    bool
		pmResource *parametermanager.Resource
		pmErr      error
	}{
		{
			name: "FileReadError",
			readFunc: func(p string) ([]byte, error) {
				return nil, cmpopts.AnyError
			},
			want:    nil,
			wantErr: true,
		},
		{
			name: "EmptyConfigFile",
			readFunc: func(p string) ([]byte, error) {
				return nil, nil
			},
			want:    nil,
			wantErr: true,
		},
		{
			name: "ConfigFileWithContents",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{"log_to_cloud": false, "cloud_properties": {"project_id": "config-project-id", "instance_id": "config-instance-id", "zone": "config-zone" } }`
				return []byte(fileContent), nil
			},
			want: &cpb.Configuration{
				CloudProperties: &cpb.CloudProperties{
					ProjectId:        "config-project-id",
					InstanceId:       "config-instance-id",
					Zone:             "config-zone",
					Image:            "test-image",
					NumericProjectId: "123456789",
					InstanceName:     "test-instance-name",
				},
				DataWarehouseEndpoint:  "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:        &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:               cpb.Configuration_INFO,
				LogToCloud:             proto.Bool(false),
				CommonDiscovery:        defaultCfg.CommonDiscovery,
				OracleConfiguration:    defaultCfg.OracleConfiguration,
				SqlserverConfiguration: defaultCfg.SqlserverConfiguration,
			},
		},
		{
			name: "MalformedConfigurationJsonFile",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{"log_to_cloud": true, "cloud_properties": {"project_id": "config-project-id", "instance_id": "config-instance-id", "zone": "config-zone", } }`
				return []byte(fileContent), nil
			},
			wantErr: true,
		},
		{
			name: "OverrideDefaultConfig",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{
					"log_level": "DEBUG",
					"log_to_cloud": false,
					"cloud_properties": {
						"project_id": "config-project-id",
						"instance_id": "config-instance-id",
						"zone": "config-zone",
						"image": "config-image"
					},
					"oracle_configuration": {
						"enabled": true,
						"oracle_discovery": {
							"enabled": true,
							"update_frequency": "240s"
						},
						"oracle_metrics": {
							"enabled": true,
							"connection_parameters": [
								{
									"username": "testuser",
									"service_name": "orcl",
									"secret": {
										"project_id": "testproject",
										"secret_name": "testsecret"
									}
								}
							],
							"collection_frequency": "120s",
							"query_timeout": "10s",
							"max_execution_threads": 20
						}
					},
					"sqlserver_configuration": {
						"enabled": true,
						"collection_configuration": {
							"collect_guest_os_metrics":true,
							"collect_sql_metrics":true,
							"collection_frequency": "600s"
						},
						"credential_configurations": [
							{
								"connection_parameters": [
									{
										"host":"test-host",
										"username":"test-user",
										"secret": {
											"project_id":"test-project",
											"secret_name":"test-secret"
										},
										"port":1433
									}
								],
								"local_collection":true
							}
						],
						"collection_timeout":"5s",
						"max_retries":5,
						"retry_frequency":"600s"
					}
				}`
				return []byte(fileContent), nil
			},
			want: &cpb.Configuration{
				CloudProperties: &cpb.CloudProperties{
					ProjectId:        "config-project-id",
					InstanceId:       "config-instance-id",
					Zone:             "config-zone",
					Image:            "config-image",
					NumericProjectId: "123456789",
					InstanceName:     "test-instance-name",
				},
				DataWarehouseEndpoint: "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:       &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:              cpb.Configuration_DEBUG,
				LogToCloud:            proto.Bool(false),
				CommonDiscovery:       defaultCfg.CommonDiscovery,
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleDiscovery: &cpb.OracleDiscovery{
						Enabled:         proto.Bool(true),
						UpdateFrequency: &dpb.Duration{Seconds: 240},
					},
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							&cpb.ConnectionParameters{
								Username:    "testuser",
								ServiceName: "orcl",
								Secret: &cpb.SecretRef{
									ProjectId:  "testproject",
									SecretName: "testsecret",
								},
							},
						},
						CollectionFrequency: &dpb.Duration{Seconds: 120},
						QueryTimeout:        &dpb.Duration{Seconds: 10},
						MaxExecutionThreads: 20,
						Queries: []*cpb.Query{
							&cpb.Query{
								Name:     "pga_memory_queries",
								Disabled: proto.Bool(false),
								Sql:      "SELECT 1",
							},
							&cpb.Query{
								Name:     "sga_memory_queries",
								Disabled: proto.Bool(false),
								Sql:      "SELECT 2",
							},
						},
					},
				},
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency:   &dpb.Duration{Seconds: 600},
						CollectGuestOsMetrics: true, CollectSqlMetrics: true,
						DbcenterMetricsCollectionFrequency: &dpb.Duration{Seconds: 3600},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{
						&cpb.SQLServerConfiguration_CredentialConfiguration{
							GuestConfigurations: &cpb.SQLServerConfiguration_CredentialConfiguration_LocalCollection{
								LocalCollection: true,
							},
							ConnectionParameters: []*cpb.ConnectionParameters{
								&cpb.ConnectionParameters{
									Host:     "test-host",
									Username: "test-user",
									Secret: &cpb.SecretRef{
										ProjectId:  "test-project",
										SecretName: "test-secret",
									},
									Port: 1433,
								}}}},
					CollectionTimeout: &dpb.Duration{Seconds: 5},
					MaxRetries:        5,
					RetryFrequency:    &dpb.Duration{Seconds: 600},
				},
			},
		},
		{
			name: "OverrideDefaultConfigWithMissingFields",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{
					"log_level": "DEBUG",
					"log_to_cloud": false,
					"cloud_properties": {
						"project_id": "config-project-id",
						"instance_id": "config-instance-id",
						"zone": "config-zone",
						"image": "config-image"
					},
					"oracle_configuration": {
						"enabled": true,
						"oracle_discovery": {
							"enabled": true,
							"update_frequency": "240s"
						},
						"oracle_metrics": {
							"enabled": true,
							"connection_parameters": [
								{
									"username": "testuser",
									"service_name": "orcl",
									"secret": {
										"project_id": "testproject",
										"secret_name": "testsecret"
									}
								}
							],
							"collection_frequency": "120s",
							"query_timeout": "10s",
							"max_execution_threads": 20,
							"queries": [
								{
									"name": "pga_memory_queries",
									"disabled": true,
									"sql": "test query"
								},
								{
									"name": "custom_queries",
									"disabled": false,
									"sql": "SELECT 3"
								}
							]
						}
					},
					"sqlserver_configuration": {
						"enabled": true,
						"collection_configuration": {
							"collect_guest_os_metrics":true,
							"collect_sql_metrics":true,
							"dbcenter_metrics_collection_frequency": "7200s"
						},
						"credential_configurations": [
							{
								"connection_parameters": [
									{
										"host":"test-host",
										"username":"test-user",
										"secret": {
											"project_id":"test-project",
											"secret_name":"test-secret"
										},
										"port":1433
									}
								],
								"local_collection":true
							}
						],
						"max_retries":5
					}
				}`
				return []byte(fileContent), nil
			},
			want: &cpb.Configuration{
				CloudProperties: &cpb.CloudProperties{
					ProjectId:        "config-project-id",
					InstanceId:       "config-instance-id",
					Zone:             "config-zone",
					Image:            "config-image",
					NumericProjectId: "123456789",
					InstanceName:     "test-instance-name",
				},
				DataWarehouseEndpoint: "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:       &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:              cpb.Configuration_DEBUG,
				LogToCloud:            proto.Bool(false),
				CommonDiscovery:       defaultCfg.CommonDiscovery,
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleDiscovery: &cpb.OracleDiscovery{
						Enabled:         proto.Bool(true),
						UpdateFrequency: &dpb.Duration{Seconds: 240},
					},
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							&cpb.ConnectionParameters{
								Username:    "testuser",
								ServiceName: "orcl",
								Secret: &cpb.SecretRef{
									ProjectId:  "testproject",
									SecretName: "testsecret",
								},
							},
						},
						CollectionFrequency: &dpb.Duration{Seconds: 120},
						QueryTimeout:        &dpb.Duration{Seconds: 10},
						MaxExecutionThreads: 20,
						Queries: []*cpb.Query{
							&cpb.Query{
								Name:     "pga_memory_queries",
								Disabled: proto.Bool(true),
								Sql:      "test query",
							},
							&cpb.Query{
								Name:     "sga_memory_queries",
								Disabled: proto.Bool(false),
								Sql:      "SELECT 2",
							},
							&cpb.Query{
								Name:     "custom_queries",
								Disabled: proto.Bool(false),
								Sql:      "SELECT 3",
							},
						},
					},
				},
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency:                &dpb.Duration{Seconds: 3600},
						CollectGuestOsMetrics:              true,
						CollectSqlMetrics:                  true,
						DbcenterMetricsCollectionFrequency: &dpb.Duration{Seconds: 7200},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{
						&cpb.SQLServerConfiguration_CredentialConfiguration{
							GuestConfigurations: &cpb.SQLServerConfiguration_CredentialConfiguration_LocalCollection{
								LocalCollection: true,
							},
							ConnectionParameters: []*cpb.ConnectionParameters{
								&cpb.ConnectionParameters{
									Host:     "test-host",
									Username: "test-user",
									Secret: &cpb.SecretRef{
										ProjectId:  "test-project",
										SecretName: "test-secret",
									},
									Port: 1433,
								}}}},
					CollectionTimeout: &dpb.Duration{Seconds: 10},
					MaxRetries:        5,
					RetryFrequency:    &dpb.Duration{Seconds: 3600},
				},
			},
		},
		{
			name: "MissingConnectionParametersOracleValidationFails",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{
					"log_level": "DEBUG",
					"log_to_cloud": false,
					"cloud_properties": {
						"project_id": "config-project-id",
						"instance_id": "config-instance-id",
						"zone": "config-zone",
						"image": "config-image"
					},
					"oracle_configuration": {
						"enabled": true,
						"oracle_discovery": {
							"enabled": true,
							"update_frequency": "240s"
						},
						"oracle_metrics": {
							"enabled": true,
							"collection_frequency": "120s",
							"query_timeout": "10s",
							"max_execution_threads": 20
						}
					},
					"sqlserver_configuration": {
						"enabled": true,
						"collection_configuration": {
							"collect_guest_os_metrics":true,
							"collect_sql_metrics":true,
							"collection_frequency": "600s"
						},
						"credential_configurations": [
							{
								"connection_parameters": [
									{
										"host":"test-host",
										"username":"test-user",
										"secret": {
											"project_id":"test-project",
											"secret_name":"test-secret"
										},
										"port":1433
									}
								],
								"local_collection":true
							}
						],
						"collection_timeout":"5s",
						"max_retries":5,
						"retry_frequency":"600s"
					}
				}`
				return []byte(fileContent), nil
			},
			wantErr: true,
		},
		{
			name: "MissingCollectionConfigurationSQLServerValidationFails",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{
					"log_level": "DEBUG",
					"log_to_cloud": false,
					"cloud_properties": {
						"project_id": "config-project-id",
						"instance_id": "config-instance-id",
						"zone": "config-zone",
						"image": "config-image"
					},
					"oracle_configuration": {
						"enabled": true,
						"oracle_discovery": {
							"enabled": true,
							"update_frequency": "240s"
						},
						"oracle_metrics": {
							"enabled": true,
							"connection_parameters": [
								{
									"username": "testuser",
									"service_name": "orcl",
									"secret": {
										"project_id": "testproject",
										"secret_name": "testsecret"
									}
								}
							],
							"collection_frequency": "120s",
							"query_timeout": "10s",
							"max_execution_threads": 20
						}
					},
					"sqlserver_configuration": {
						"enabled": true,
						"credential_configurations": [
							{
								"connection_parameters": [
									{
										"host":"test-host",
										"username":"test-user",
										"secret": {
											"project_id":"test-project",
											"secret_name":"test-secret"
										},
										"port":1433
									}
								],
								"local_collection":true
							}
						],
						"collection_timeout":"5s",
						"max_retries":5,
						"retry_frequency":"600s"
					}
				}`
				return []byte(fileContent), nil
			},
			wantErr: true,
		},
		{
			name: "PMSuccess",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{"log_to_cloud": true, "parameter_manager_config": {"project":"p", "location":"l", "parameter_name":"n"}}`
				return []byte(fileContent), nil
			},
			pmResource: &parametermanager.Resource{
				Data: `{"log_to_cloud": false}`,
			},
			want: &cpb.Configuration{
				CloudProperties:        defaultCloudProps,
				DataWarehouseEndpoint:  "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:        &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:               cpb.Configuration_INFO,
				LogToCloud:             proto.Bool(false),
				CommonDiscovery:        defaultCfg.CommonDiscovery,
				OracleConfiguration:    defaultCfg.OracleConfiguration,
				SqlserverConfiguration: defaultCfg.SqlserverConfiguration,
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
		},
		{
			name: "PMFetchError",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{"log_to_cloud": true, "parameter_manager_config": {"project":"p", "location":"l", "parameter_name":"n"}}`
				return []byte(fileContent), nil
			},
			pmErr: errors.New("PM fetch error"),
			want: &cpb.Configuration{
				CloudProperties:        defaultCloudProps,
				DataWarehouseEndpoint:  "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:        &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:               cpb.Configuration_INFO,
				LogToCloud:             proto.Bool(true),
				CommonDiscovery:        defaultCfg.CommonDiscovery,
				OracleConfiguration:    defaultCfg.OracleConfiguration,
				SqlserverConfiguration: defaultCfg.SqlserverConfiguration,
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
		},
		{
			name: "PMInvalidJSON",
			readFunc: func(p string) ([]byte, error) {
				fileContent := `{"log_to_cloud": true, "parameter_manager_config": {"project":"p", "location":"l", "parameter_name":"n"}}`
				return []byte(fileContent), nil
			},
			pmResource: &parametermanager.Resource{
				Data: `{"log_to_cloud": false`,
			},
			want: &cpb.Configuration{
				CloudProperties:        defaultCloudProps,
				DataWarehouseEndpoint:  "https://workloadmanager-datawarehouse.googleapis.com/",
				AgentProperties:        &cpb.AgentProperties{Name: AgentName, Version: AgentVersion},
				LogLevel:               cpb.Configuration_INFO,
				LogToCloud:             proto.Bool(true),
				CommonDiscovery:        defaultCfg.CommonDiscovery,
				OracleConfiguration:    defaultCfg.OracleConfiguration,
				SqlserverConfiguration: defaultCfg.SqlserverConfiguration,
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fetchParameter = func(ctx context.Context, client *parametermanager.Client, projectID, location, parameterName, version string) (*parametermanager.Resource, error) {
				return test.pmResource, test.pmErr
			}
			got, _, err := Load(test.path, test.readFunc, defaultCloudProps, nil)
			if (err != nil) != test.wantErr {
				t.Fatalf("Read(%s) returned error: %v, want error: %v", test.path, err, test.wantErr)
			}
			opts := []cmp.Option{
				protocmp.Transform(),
				protocmp.SortRepeatedFields(&cpb.OracleMetrics{}, "queries"),
			}
			if diff := cmp.Diff(test.want, got, opts...); diff != "" {
				t.Errorf("Load(%s) returned unexpected diff (-want +got):\n%s", test.path, diff)
			}
		})
	}
}

func TestLogLevelToZapcore(t *testing.T) {
	tests := []struct {
		name  string
		level cpb.Configuration_LogLevel
		want  zapcore.Level
	}{
		{
			name:  "INFO",
			level: cpb.Configuration_INFO,
			want:  zapcore.InfoLevel,
		},
		{
			name:  "DEBUG",
			level: cpb.Configuration_DEBUG,
			want:  zapcore.DebugLevel,
		},
		{
			name:  "WARNING",
			level: cpb.Configuration_WARNING,
			want:  zapcore.WarnLevel,
		},
		{
			name:  "ERROR",
			level: cpb.Configuration_ERROR,
			want:  zapcore.ErrorLevel,
		},
		{
			name:  "UNKNOWN",
			level: cpb.Configuration_UNDEFINED,
			want:  zapcore.InfoLevel,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := LogLevelToZapcore(test.level)
			if got != test.want {
				t.Errorf("LogLevelToZapcore(%v) = %v, want: %v", test.level, got, test.want)
			}
		})
	}
}

func TestValidateOracleConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config *cpb.Configuration
		want   error
	}{
		{
			name: "ValidConfiguration",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								Username:    "testuser",
								ServiceName: "orcl",
								Secret: &cpb.SecretRef{
									ProjectId:  "testproject",
									SecretName: "testsecret",
								},
							},
						},
					},
				},
			},
		},
		{
			name: "OracleMetricsEnabled_NoConnectionParameters",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
					},
				},
			},
			want: errMissingConnectionParameters,
		},
		{
			name: "OracleMetricsEnabled_NoUsername",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								ServiceName: "orcl",
								Secret: &cpb.SecretRef{
									ProjectId:  "testproject",
									SecretName: "testsecret",
								},
							},
						},
					},
				},
			},
			want: errMissingUsername,
		},
		{
			name: "OracleMetricsEnabled_NoServiceName",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								Username: "testuser",
								Secret: &cpb.SecretRef{
									ProjectId:  "testproject",
									SecretName: "testsecret",
								},
							},
						},
					},
				},
			},
			want: errMissingServiceName,
		},
		{
			name: "OracleMetricsEnabled_NoSecret",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								Username:    "testuser",
								ServiceName: "orcl",
							},
						},
					},
				},
			},
			want: errMissingSecret,
		},
		{
			name: "OracleMetricsEnabled_NoProjectID",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								Username:    "testuser",
								ServiceName: "orcl",
								Secret:      &cpb.SecretRef{SecretName: "testsecret"},
							},
						},
					},
				},
			},
			want: errMissingProjectID,
		},
		{
			name: "OracleMetricsEnabled_NoSecretName",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleMetrics: &cpb.OracleMetrics{
						Enabled: proto.Bool(true),
						ConnectionParameters: []*cpb.ConnectionParameters{
							{
								Username:    "testuser",
								ServiceName: "orcl",
								Secret:      &cpb.SecretRef{ProjectId: "testproject"},
							},
						},
					},
				},
			},
			want: errMissingSecretName,
		},
		{
			name: "OracleHandlersMissingConnectionParameters",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled:        proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{},
				},
			},
			want: errMissingConnectionParameters,
		},
		{
			name: "OracleHandlersMissingUsername",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							ServiceName: "orcl",
							Secret: &cpb.SecretRef{
								ProjectId:  "testproject",
								SecretName: "testsecret",
							},
						},
					},
				},
			},
			want: errMissingUsername,
		},
		{
			name: "OracleHandlersMissingServiceName",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							Username: "testuser",
							Secret: &cpb.SecretRef{
								ProjectId:  "testproject",
								SecretName: "testsecret",
							},
						},
					},
				},
			},
			want: errMissingServiceName,
		},
		{
			name: "OracleHandlersMissingSecret",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							Username:    "testuser",
							ServiceName: "orcl",
						},
					},
				},
			},
			want: errMissingSecret,
		},
		{
			name: "OracleHandlersMissingProjectID",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							Username:    "testuser",
							ServiceName: "orcl",
							Secret:      &cpb.SecretRef{SecretName: "testsecret"},
						},
					},
				},
			},
			want: errMissingProjectID,
		},
		{
			name: "OracleHandlersMissingSecretName",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							Username:    "testuser",
							ServiceName: "orcl",
							Secret:      &cpb.SecretRef{ProjectId: "testproject"},
						},
					},
				},
			},
			want: errMissingSecretName,
		},
		{
			name: "OracleHandlersValidConfiguration",
			config: &cpb.Configuration{
				OracleConfiguration: &cpb.OracleConfiguration{
					Enabled: proto.Bool(true),
					OracleHandlers: &cpb.OracleConfiguration_OracleHandlers{
						ConnectionParameters: &cpb.ConnectionParameters{
							Username:    "testuser",
							ServiceName: "orcl",
							Secret: &cpb.SecretRef{
								ProjectId:  "testproject",
								SecretName: "testsecret",
							},
						},
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateOracleConfiguration(tc.config)
			if !errors.Is(err, tc.want) {
				t.Errorf("validateOracleConfiguration() got %v, want: %v", err, tc.want)
			}
		})
	}
}

func TestValidateSQLServerConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config *cpb.Configuration
		want   error
	}{
		{
			name: "ValidConfiguration",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency: &dpb.Duration{
							Seconds: 3600,
						}},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
				},
			},
		},
		{
			name: "CollectionConfigurationNotProvided",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled:                  proto.Bool(true),
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
				},
			},
			want: sqlServerConfigurationErrors["errMissingCollectionConfiguration"],
		},
		{
			name: "InvalidCollectionFrequency",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency: &dpb.Duration{Seconds: -1},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
				},
			},
			want: sqlServerConfigurationErrors["errInvalidCollectionFrequency"],
		},
		{
			name: "UnsetCollectionFrequencyWithOtherFieldsSet",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectGuestOsMetrics: true,
						CollectSqlMetrics:     true,
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
				},
			},
		},
		{
			name: "CredentialConfigurationsNotProvided",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled:                 proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{},
					CollectionTimeout:       &dpb.Duration{Seconds: 10},
					RetryFrequency:          &dpb.Duration{Seconds: 3600},
				},
			},
			want: sqlServerConfigurationErrors["errMissingCredentialConfigurations"],
		},
		{
			name: "InvalidCollectionTimeout",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency: &dpb.Duration{Seconds: 3600},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: -1},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
				},
			},
			want: sqlServerConfigurationErrors["errInvalidCollectionTimeout"],
		},
		{
			name: "InvalidRetryFrequency",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency: &dpb.Duration{Seconds: 3600},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: -1},
				},
			},
			want: sqlServerConfigurationErrors["errInvalidRetryFrequency"],
		},
		{
			name: "InvalidMaxRetries",
			config: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{
					Enabled: proto.Bool(true),
					CollectionConfiguration: &cpb.SQLServerConfiguration_CollectionConfiguration{
						CollectionFrequency: &dpb.Duration{Seconds: 3600},
					},
					CredentialConfigurations: []*cpb.SQLServerConfiguration_CredentialConfiguration{},
					CollectionTimeout:        &dpb.Duration{Seconds: 10},
					RetryFrequency:           &dpb.Duration{Seconds: 3600},
					MaxRetries:               -1,
				},
			},
			want: sqlServerConfigurationErrors["errInvalidMaxRetries"],
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSQLServerConfiguration(tc.config)
			if !errors.Is(err, tc.want) {
				t.Errorf("validateSQLServerConfiguration() got %v, want: %v", err, tc.want)
			}
		})
	}
}

func TestMergeQueries(t *testing.T) {
	tests := []struct {
		name string
		dst  []*cpb.Query
		src  []*cpb.Query
		want []*cpb.Query
	}{
		{
			name: "MergeQueries",
			dst: []*cpb.Query{
				&cpb.Query{
					Name: "query1",
					Sql:  "query1",
				},
				&cpb.Query{
					Name: "query2",
					Sql:  "query2",
				},
			},
			src: []*cpb.Query{
				&cpb.Query{
					Name: "query1",
					Sql:  "query1_updated",
				},
			},
			want: []*cpb.Query{
				&cpb.Query{
					Name: "query1",
					Sql:  "query1_updated",
				},
				&cpb.Query{
					Name: "query2",
					Sql:  "query2",
				},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := mergeQueries(test.dst, test.src)
			opts := []cmp.Option{
				protocmp.Transform(),
				cmpopts.SortSlices(func(m1, m2 *cpb.Query) bool { return m1.GetName() < m2.GetName() }),
			}
			if diff := cmp.Diff(test.want, got, opts...); diff != "" {
				t.Errorf("mergeQueries() returned unexpected diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEnsureConfigExists(t *testing.T) {
	tests := []struct {
		name     string
		stat     StatFile
		mkdirall MkdirAll
		write    WriteConfigFile
		wantErr  error
	}{
		{
			name: "FileExists",
			stat: func(string) (os.FileInfo, error) {
				return nil, nil
			},
			mkdirall: nil,
			write:    nil,
			wantErr:  nil,
		},
		{
			name: "FileDoesNotExist",
			stat: func(string) (os.FileInfo, error) {
				return nil, os.ErrNotExist
			},
			mkdirall: func(string, os.FileMode) error {
				return nil
			},
			write: func(string, []byte, os.FileMode) error {
				return nil
			},
			wantErr: nil,
		},
		{
			name: "StatErrorNotFileNotExists",
			stat: func(string) (os.FileInfo, error) {
				return nil, os.ErrPermission
			},
			mkdirall: func(string, os.FileMode) error {
				return nil
			},
			write: func(string, []byte, os.FileMode) error {
				return nil
			},
			wantErr: os.ErrPermission,
		},
		{
			name: "MkdirAllError",
			stat: func(string) (os.FileInfo, error) {
				return nil, os.ErrNotExist
			},
			mkdirall: func(string, os.FileMode) error {
				return os.ErrPermission
			},
			write: func(string, []byte, os.FileMode) error {
				return nil
			},
			wantErr: os.ErrPermission,
		},
		{
			name: "WriteError",
			stat: func(string) (os.FileInfo, error) {
				return nil, os.ErrNotExist
			},
			mkdirall: func(string, os.FileMode) error {
				return nil
			},
			write: func(string, []byte, os.FileMode) error {
				return os.ErrPermission
			},
			wantErr: os.ErrPermission,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ensureConfigExists(test.stat, test.mkdirall, test.write)
			if !errors.Is(err, test.wantErr) {
				t.Errorf("EnsureConfigExists() returned error: %v, want error: %v", err, test.wantErr)
			}
		})
	}
}

func TestWriteConfigToFile(t *testing.T) {
	config := &cpb.Configuration{
		LogLevel:   cpb.Configuration_INFO,
		LogToCloud: proto.Bool(true),
		CommonDiscovery: &cpb.CommonDiscovery{
			Enabled:             proto.Bool(true),
			CollectionFrequency: &dpb.Duration{Seconds: 3600},
		},
	}
	f, err := os.CreateTemp("", "test_config")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	err = WriteConfigToFile(config, f.Name(), os.WriteFile)
	if err != nil {
		t.Fatalf("WriteConfigToFile() got error: %v, want error: %t", err, false)
	}
	contents, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("Failed to read file: %v", err)
	}
	got := &cpb.Configuration{}
	if err := protojson.Unmarshal(contents, got); err != nil {
		t.Fatalf("Failed to unmarshal config: %v", err)
	}
	if diff := cmp.Diff(config, got, protocmp.Transform()); diff != "" {
		t.Errorf("WriteConfigToFile() returned unexpected diff (-want +got):\n%s", diff)
	}
}

func TestMergePMConfig(t *testing.T) {
	origFetchParameter := fetchParameter
	defer func() { fetchParameter = origFetchParameter }()

	tests := []struct {
		name        string
		startConfig *cpb.Configuration
		pmResource  *parametermanager.Resource
		pmErr       error
		wantConfig  *cpb.Configuration
		wantVersion string
	}{
		{
			name: "NoPMConfig",
			startConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
			},
			wantConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
			},
			wantVersion: "",
		},
		{
			name: "PMConfigFoundAndMerged",
			startConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			pmResource: &parametermanager.Resource{
				Data:    `{"log_to_cloud": false}`,
				Version: "v1",
			},
			wantConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(false),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			wantVersion: "v1",
		},
		{
			name: "PMCannotEnableSQLServerRemoteCollection",
			startConfig: &cpb.Configuration{
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			pmResource: &parametermanager.Resource{
				Data:    `{"sqlserver_configuration": {"remote_collection": true, "max_retries": 7}}`,
				Version: "v1",
			},
			wantConfig: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{MaxRetries: 7},
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			wantVersion: "v1",
		},
		{
			name: "PMKeepsSQLServerRemoteCollectionEnabledInConfig",
			startConfig: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{RemoteCollection: true},
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			pmResource: &parametermanager.Resource{
				Data:    `{"sqlserver_configuration": {"remote_collection": true, "max_retries": 7}}`,
				Version: "v1",
			},
			wantConfig: &cpb.Configuration{
				SqlserverConfiguration: &cpb.SQLServerConfiguration{RemoteCollection: true, MaxRetries: 7},
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			wantVersion: "v1",
		},
		{
			name: "PMFetchError",
			startConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			pmErr: errors.New("fetch error"),
			wantConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			wantVersion: "",
		},
		{
			name: "PMUnmarshalError",
			startConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			pmResource: &parametermanager.Resource{
				Data:    `invalid json`,
				Version: "v1",
			},
			wantConfig: &cpb.Configuration{
				LogToCloud: proto.Bool(true),
				ParameterManagerConfig: &cpb.ParameterManagerConfig{
					Project: "p", Location: "l", ParameterName: "n",
				},
			},
			wantVersion: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fetchParameter = func(ctx context.Context, client *parametermanager.Client, projectID, location, parameterName, version string) (*parametermanager.Resource, error) {
				return tc.pmResource, tc.pmErr
			}

			gotConfig, gotVersion := mergePMConfig(context.Background(), nil, tc.startConfig)

			if diff := cmp.Diff(tc.wantConfig, gotConfig, protocmp.Transform()); diff != "" {
				t.Errorf("mergePMConfig() config mismatch (-want +got):\n%s", diff)
			}
			if gotVersion != tc.wantVersion {
				t.Errorf("mergePMConfig() version = %v, want %v", gotVersion, tc.wantVersion)
			}
		})
	}
}

func TestValidateParameterManagerConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		config  *cpb.ParameterManagerConfig
		wantErr bool
	}{
		{
			name:    "NilConfigPassesValidation",
			config:  nil,
			wantErr: false,
		},
		{
			name: "ValidConfigPassesValidation",
			config: &cpb.ParameterManagerConfig{
				Project:       "p",
				Location:      "l",
				ParameterName: "n",
			},
			wantErr: false,
		},
		{
			name: "MissingProjectFailsValidation",
			config: &cpb.ParameterManagerConfig{
				Location:      "l",
				ParameterName: "n",
			},
			wantErr: true,
		},
		{
			name: "MissingLocationFailsValidation",
			config: &cpb.ParameterManagerConfig{
				Project:       "p",
				ParameterName: "n",
			},
			wantErr: true,
		},
		{
			name: "MissingParameterNameFailsValidation",
			config: &cpb.ParameterManagerConfig{
				Project:  "p",
				Location: "l",
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateParameterManagerConfiguration(tc.config)
			if (err != nil) != tc.wantErr {
				t.Errorf("ValidateParameterManagerConfiguration() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
