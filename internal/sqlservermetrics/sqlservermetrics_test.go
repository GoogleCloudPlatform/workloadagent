/*
Copyright 2026 Google LLC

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

package sqlservermetrics

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/GoogleCloudPlatform/workloadagent/internal/sqlservermetrics/sqlserverutils"
	configpb "github.com/GoogleCloudPlatform/workloadagent/protos/configuration"
)

type fakeGCEClient struct {
	getSecret func(ctx context.Context, projectID, secretName string) (string, error)
}

func (f *fakeGCEClient) GetSecret(ctx context.Context, projectID, secretName string) (string, error) {
	if f.getSecret != nil {
		return f.getSecret(ctx, projectID, secretName)
	}
	return "", errors.New("GetSecret not implemented")
}

func TestPingDB(t *testing.T) {
	tests := []struct {
		name       string
		config     *configpb.SQLServerConfiguration
		gce        GCEInterface
		cloudProps *configpb.CloudProperties
		wantErr    bool
		wantErrMsg string
	}{
		{
			name: "PingDBConnectionFailure",
			config: &configpb.SQLServerConfiguration{
				CredentialConfigurations: []*configpb.SQLServerConfiguration_CredentialConfiguration{
					{
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Host:     "localhost",
								Username: "user",
								Port:     1433,
								Secret: &configpb.SecretRef{
									SecretName: "secret",
								},
							},
						},
					},
				},
			},
			gce: &fakeGCEClient{
				getSecret: func(ctx context.Context, projectID, secretName string) (string, error) {
					return "password", nil
				},
			},
			cloudProps: &configpb.CloudProperties{
				ProjectId: "test-project",
			},
			wantErr:    true,
			wantErrMsg: "failed to ping host",
		},
		{
			name: "GetSecretFailure",
			config: &configpb.SQLServerConfiguration{
				CredentialConfigurations: []*configpb.SQLServerConfiguration_CredentialConfiguration{
					{
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Host:     "localhost",
								Username: "user",
								Port:     1433,
								Secret: &configpb.SecretRef{
									SecretName: "secret",
								},
							},
						},
					},
				},
			},
			gce: &fakeGCEClient{
				getSecret: func(ctx context.Context, projectID, secretName string) (string, error) {
					return "", errors.New("secret error")
				},
			},
			cloudProps: &configpb.CloudProperties{
				ProjectId: "test-project",
			},
			wantErr:    true,
			wantErrMsg: "failed to get secret",
		},
		{
			name: "NonLocalHost",
			config: &configpb.SQLServerConfiguration{
				CredentialConfigurations: []*configpb.SQLServerConfiguration_CredentialConfiguration{
					{
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Host:     "203.0.113.7",
								Username: "user",
								Port:     1433,
								Secret: &configpb.SecretRef{
									SecretName: "secret",
								},
							},
						},
					},
				},
			},
			gce: &fakeGCEClient{
				getSecret: func(ctx context.Context, projectID, secretName string) (string, error) {
					return "", errors.New("unexpected GetSecret call")
				},
			},
			cloudProps: &configpb.CloudProperties{
				ProjectId: "test-project",
			},
			wantErr:    true,
			wantErrMsg: "is not local to this VM",
		},
		{
			name: "SuccessWithExplicitProjectID",
			config: &configpb.SQLServerConfiguration{
				CredentialConfigurations: []*configpb.SQLServerConfiguration_CredentialConfiguration{
					{
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Host:     "localhost",
								Username: "user",
								Port:     1433,
								Secret: &configpb.SecretRef{
									ProjectId:  "explicit-project",
									SecretName: "secret",
								},
							},
						},
					},
				},
			},
			gce: &fakeGCEClient{
				getSecret: func(ctx context.Context, projectID, secretName string) (string, error) {
					if projectID != "explicit-project" {
						return "", fmt.Errorf("got projectID %q, want %q", projectID, "explicit-project")
					}
					return "password", nil
				},
			},
			cloudProps: &configpb.CloudProperties{
				ProjectId: "fallback-project",
			},
			wantErr:    true, // Fails on actual Ping because localhost is not listening
			wantErrMsg: "failed to ping host",
		},
		{
			name: "SuccessWithFallbackProjectID",
			config: &configpb.SQLServerConfiguration{
				CredentialConfigurations: []*configpb.SQLServerConfiguration_CredentialConfiguration{
					{
						ConnectionParameters: []*configpb.ConnectionParameters{
							{
								Host:     "localhost",
								Username: "user",
								Port:     1433,
								Secret: &configpb.SecretRef{
									SecretName: "secret",
								},
							},
						},
					},
				},
			},
			gce: &fakeGCEClient{
				getSecret: func(ctx context.Context, projectID, secretName string) (string, error) {
					if projectID != "fallback-project" {
						return "", fmt.Errorf("got projectID %q, want %q", projectID, "fallback-project")
					}
					return "password", nil
				},
			},
			cloudProps: &configpb.CloudProperties{
				ProjectId: "fallback-project",
			},
			wantErr:    true, // Fails on actual Ping because localhost is not listening
			wantErrMsg: "failed to ping host",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &SQLServerMetrics{Config: tc.config}
			err := s.PingDB(context.Background(), tc.gce, tc.cloudProps)
			if (err != nil) != tc.wantErr {
				t.Errorf("PingDB() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr && tc.wantErrMsg != "" {
				if err == nil {
					t.Errorf("PingDB() expected error containing %q, got nil", tc.wantErrMsg)
				} else if !strings.Contains(err.Error(), tc.wantErrMsg) {
					t.Errorf("PingDB() error = %v, want error containing %q", err, tc.wantErrMsg)
				}
			}
		})
	}
}

// testAddrs are the interface addresses of the fake VM used in these tests.
var testAddrs = []net.Addr{
	&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
	&net.IPNet{IP: net.ParseIP("10.128.0.5"), Mask: net.CIDRMask(32, 32)},
	&net.IPAddr{IP: net.ParseIP("fd20::5")},
}

func TestIsLocalHost(t *testing.T) {
	const hostname = "sql-vm.us-central1-a.c.test-project.internal"
	tests := []struct {
		name     string
		host     string
		hostname string
		want     bool
	}{
		{name: "Empty", host: "", hostname: hostname, want: true},
		{name: "Dot", host: ".", hostname: hostname, want: true},
		{name: "LocalAlias", host: "(LOCAL)", hostname: hostname, want: true},
		{name: "Localhost", host: "LocalHost", hostname: hostname, want: true},
		{name: "LoopbackIPv4", host: "127.0.0.1", hostname: hostname, want: true},
		{name: "LoopbackIPv6", host: "::1", hostname: hostname, want: true},
		{name: "OwnIPv4", host: "10.128.0.5", hostname: hostname, want: true},
		{name: "OwnIPv6", host: "fd20::5", hostname: hostname, want: true},
		{name: "OwnHostname", host: "SQL-VM.us-central1-a.c.test-project.internal", hostname: hostname, want: true},
		{name: "OwnShortHostname", host: "sql-vm", hostname: hostname, want: true},
		{name: "NamedInstance", host: `localhost\SQLEXPRESS`, hostname: hostname, want: true},
		{name: "NamedInstanceOnDot", host: `.\INST_1`, hostname: hostname, want: true},
		{name: "OtherIPv4", host: "10.128.0.6", hostname: hostname, want: false},
		{name: "PublicIPv4", host: "203.0.113.7", hostname: hostname, want: false},
		{name: "OtherHostname", host: "other-vm", hostname: hostname, want: false},
		{name: "ShortNameAsPrefixOfOtherDomain", host: "sql-vm.other.example", hostname: hostname, want: false},
		{name: "LocalhostAsPrefixOfOtherDomain", host: "localhost.other.example", hostname: hostname, want: false},
		{name: "HostWithDelimiter", host: "localhost;server=203.0.113.7", hostname: hostname, want: false},
		{name: "InstanceWithDelimiter", host: `localhost\a;server=203.0.113.7`, hostname: hostname, want: false},
		{name: "ProtocolPrefix", host: "tcp:203.0.113.7", hostname: hostname, want: false},
		{name: "HostWithPort", host: "203.0.113.7,1433", hostname: hostname, want: false},
		{name: "SurroundingSpace", host: " 203.0.113.7", hostname: hostname, want: false},
		{name: "EmptyInstance", host: `localhost\`, hostname: hostname, want: false},
		{name: "UnknownHostnameRejectsNames", host: "sql-vm", hostname: "", want: false},
		{name: "UnknownHostnameAcceptsLoopback", host: "localhost", hostname: "", want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isLocalHost(tc.host, tc.hostname, testAddrs); got != tc.want {
				t.Errorf("isLocalHost(%q, %q, testAddrs) = %v, want %v", tc.host, tc.hostname, got, tc.want)
			}
		})
	}
}

func TestValidateSQLTarget(t *testing.T) {
	const hostname = "sql-vm"
	tests := []struct {
		name    string
		remote  bool
		sqlCfg  *sqlserverutils.SQLConfig
		wantErr string
	}{
		{
			name:   "LocalHost",
			sqlCfg: &sqlserverutils.SQLConfig{Host: ".", Username: "sa"},
		},
		{
			name:    "LocalCollectionRejectsOtherHost",
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "203.0.113.7", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:   "RemoteCollectionAllowsOtherHost",
			remote: true,
			sqlCfg: &sqlserverutils.SQLConfig{Host: "203.0.113.7", Username: "sa"},
		},
		{
			name:   "RemoteCollectionAllowsHostname",
			remote: true,
			sqlCfg: &sqlserverutils.SQLConfig{Host: "sql-vm_2.c.test-project.internal", Username: "sa"},
		},
		{
			name:   "RemoteCollectionAllowsIPv6",
			remote: true,
			sqlCfg: &sqlserverutils.SQLConfig{Host: "fd20::6", Username: "sa"},
		},
		{
			name:   "RemoteCollectionAllowsNamedInstance",
			remote: true,
			sqlCfg: &sqlserverutils.SQLConfig{Host: `203.0.113.7\SQLEXPRESS`, Username: "sa"},
		},
		{
			name:    "RemoteCollectionRejectsHostWithURLDelimiters",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "10.0.0.9?encrypt=disable#", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsHostWithSemicolon",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "10.0.0.9;encrypt=disable", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsHostWithUserinfo",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "x@10.0.0.9", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsHostWithPath",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "10.0.0.9/i", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsHostWithSpace",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "10.0.0.9 ", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsHostWithNewline",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "10.0.0.9\n", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "RemoteCollectionRejectsInstanceWithURLDelimiters",
			remote:  true,
			sqlCfg:  &sqlserverutils.SQLConfig{Host: `10.0.0.9\a?encrypt=disable#f`, Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
		{
			name:    "LocalCollectionRejectsHostWithSemicolon",
			sqlCfg:  &sqlserverutils.SQLConfig{Host: "localhost;encrypt=disable", Username: "sa"},
			wantErr: `invalid value for "host"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSQLTarget(tc.remote, tc.sqlCfg, hostname, testAddrs)
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("validateSQLTarget(%v, %+v) returned an unexpected error: %v", tc.remote, tc.sqlCfg, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("validateSQLTarget(%v, %+v) = %v, want error containing %q", tc.remote, tc.sqlCfg, err, tc.wantErr)
			}
		})
	}
}

// wantSQLConnectionQuery holds the connection properties that every URL built
// by sqlConnectionURL must carry, and no others.
var wantSQLConnectionQuery = url.Values{
	"encrypt":                {"true"},
	"trustservercertificate": {"true"},
}

func TestSQLConnectionURL(t *testing.T) {
	// target holds the connection properties that the SQL Server driver reads
	// from a sqlserver:// URL. The driver splits the URL with net/url, so the
	// test does the same.
	type target struct {
		Host     string
		Instance string
		Port     string
		User     string
		Password string
	}
	tests := []struct {
		name     string
		sqlCfg   *sqlserverutils.SQLConfig
		password string
		want     target
	}{
		{
			name:     "Localhost",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "EmptyHost",
			sqlCfg:   &sqlserverutils.SQLConfig{Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "Dot",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: ".", Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "LocalAlias",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "(LOCAL)", Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "NamedInstanceOnDot",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: `.\SQLEXPRESS`, Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Instance: "SQLEXPRESS", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "NamedInstanceOnHostname",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: `sql-vm\INST_1`, Username: "sa", PortNumber: 50000},
			password: "pw",
			want:     target{Host: "sql-vm", Instance: "INST_1", Port: "50000", User: "sa", Password: "pw"},
		},
		{
			name:     "IPv6",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "fd20::5", Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "fd20::5", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "PasswordWithSemicolon",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: "p;encrypt=disable;server=203.0.113.7",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "p;encrypt=disable;server=203.0.113.7"},
		},
		{
			name:     "PasswordWithQuote",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: `p"w;d`,
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: `p"w;d`},
		},
		{
			name:     "PasswordWithURLDelimiters",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: "p@203.0.113.7:1/i?encrypt=disable&x=%41#f",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "p@203.0.113.7:1/i?encrypt=disable&x=%41#f"},
		},
		{
			name:     "PasswordWithInnerSpaces",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: " p w ",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: " p w "},
		},
		{
			name:     "PasswordWithTrailingLineEnding",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: "sa", PortNumber: 1433},
			password: "pw\r\n",
			want:     target{Host: "localhost", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "UsernameWithDelimiters",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "localhost", Username: `sa;server=203.0.113.7:x@y"`, PortNumber: 1433},
			password: "pw",
			want:     target{Host: "localhost", Port: "1433", User: `sa;server=203.0.113.7:x@y"`, Password: "pw"},
		},
		{
			name:     "HostWithSemicolon",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: "10.0.0.9;encrypt=disable", Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "10.0.0.9;encrypt=disable", Port: "1433", User: "sa", Password: "pw"},
		},
		{
			name:     "InstanceWithURLDelimiters",
			sqlCfg:   &sqlserverutils.SQLConfig{Host: `10.0.0.9\a?encrypt=disable#f`, Username: "sa", PortNumber: 1433},
			password: "pw",
			want:     target{Host: "10.0.0.9", Instance: "a?encrypt=disable#f", Port: "1433", User: "sa", Password: "pw"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := sqlConnectionURL(tc.sqlCfg, tc.password)
			u, err := url.Parse(conn)
			if err != nil {
				t.Fatalf("url.Parse(sqlConnectionURL(%+v, %q)) failed: %v", tc.sqlCfg, tc.password, err)
			}
			if u.Scheme != "sqlserver" {
				t.Errorf("sqlConnectionURL(%+v, %q) has scheme %q, want %q", tc.sqlCfg, tc.password, u.Scheme, "sqlserver")
			}
			password, _ := u.User.Password()
			got := target{Host: u.Hostname(), Instance: strings.TrimPrefix(u.Path, "/"), Port: u.Port(), User: u.User.Username(), Password: password}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("sqlConnectionURL(%+v, %q) returned an unexpected diff (-want +got):\n%s", tc.sqlCfg, tc.password, diff)
			}
			if diff := cmp.Diff(wantSQLConnectionQuery, u.Query()); diff != "" {
				t.Errorf("sqlConnectionURL(%+v, %q) returned unexpected connection properties (-want +got):\n%s", tc.sqlCfg, tc.password, diff)
			}
			if u.Fragment != "" {
				t.Errorf("sqlConnectionURL(%+v, %q) has fragment %q, want none", tc.sqlCfg, tc.password, u.Fragment)
			}
		})
	}
}

// TestSQLConnectionURLMalformedHostKeepsEncryption checks that a host that
// validateSQLTarget rejects cannot turn off encryption even if it reaches
// sqlConnectionURL: the result is either not a valid URL, which the driver
// refuses, or still carries the port and the encryption properties.
func TestSQLConnectionURLMalformedHostKeepsEncryption(t *testing.T) {
	hosts := []string{
		"10.0.0.9?encrypt=disable#",
		"10.0.0.9?encrypt=disable&x=",
		"10.0.0.9#",
		"10.0.0.9/i?encrypt=disable#",
		"x@10.0.0.9",
		"10.0.0.9;encrypt=disable",
		"10.0.0.9 ",
		"10.0.0.9\n",
		"10.0.0.9%3Fencrypt=disable%23",
	}
	for _, host := range hosts {
		t.Run(host, func(t *testing.T) {
			sqlCfg := &sqlserverutils.SQLConfig{Host: host, Username: "sa", PortNumber: 1433}
			u, err := url.Parse(sqlConnectionURL(sqlCfg, "pw"))
			if err != nil {
				return
			}
			if diff := cmp.Diff(wantSQLConnectionQuery, u.Query()); diff != "" {
				t.Errorf("sqlConnectionURL(%+v, %q) returned unexpected connection properties (-want +got):\n%s", sqlCfg, "pw", diff)
			}
			if u.Port() != "1433" {
				t.Errorf("sqlConnectionURL(%+v, %q) has port %q, want %q", sqlCfg, "pw", u.Port(), "1433")
			}
			if u.Fragment != "" {
				t.Errorf("sqlConnectionURL(%+v, %q) has fragment %q, want none", sqlCfg, "pw", u.Fragment)
			}
		})
	}
}
