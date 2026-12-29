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

// Package sqlservermetrics run SQL and OS collections and sends metrics to workload manager.
package sqlservermetrics

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v3/disk"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce/metadataserver"

	bo "github.com/cenkalti/backoff/v4"
	retry "github.com/sethvargo/go-retry"
	"github.com/GoogleCloudPlatform/workloadagent/internal/sqlservermetrics/sqlcollector"
	"github.com/GoogleCloudPlatform/workloadagent/internal/sqlservermetrics/wlm"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/gce"

	"github.com/GoogleCloudPlatform/workloadagent/internal/databasecenter"
	"github.com/GoogleCloudPlatform/workloadagent/internal/sqlservermetrics/sqlserverutils"
	configpb "github.com/GoogleCloudPlatform/workloadagent/protos/configuration"
	"github.com/GoogleCloudPlatform/workloadagentplatform/sharedlibraries/log"
)

// GCEInterface defines the GCE services required by SQLServerMetrics.
type GCEInterface interface {
	GetSecret(ctx context.Context, projectID, secretName string) (string, error)
}

// PingDB checks connectivity to the SQL Server databases.
func (s *SQLServerMetrics) PingDB(ctx context.Context, gceService GCEInterface, cloudProps *configpb.CloudProperties) error {
	for _, credentialCfg := range s.Config.GetCredentialConfigurations() {
		guestCfg := guestConfigFromCredential(credentialCfg)
		for _, sqlCfg := range sqlConfigFromCredential(credentialCfg) {
			if err := validateCredCfgSQL(s.Config.GetRemoteCollection(), runtime.GOOS == "windows", sqlCfg, guestCfg, cloudProps.GetInstanceId(), cloudProps.GetInstanceName()); err != nil {
				return fmt.Errorf("%v for host: %s", err, sqlCfg.Host)
			}
			if err := s.checkSQLTarget(sqlCfg); err != nil {
				return err
			}
			projectID := sqlCfg.ProjectID
			if projectID == "" {
				projectID = cloudProps.GetProjectId()
			}
			pswd, err := gceService.GetSecret(ctx, projectID, sqlCfg.SecretName)
			if err != nil {
				return fmt.Errorf("failed to get secret for host %s: %v", sqlCfg.Host, err)
			}
			conn := sqlConnectionURL(sqlCfg, pswd)
			windows := false
			if runtime.GOOS == "windows" {
				windows = !guestCfg.LinuxRemote
			}
			err = func(ctx context.Context, conn string, windows bool) error {
				c, err := sqlcollector.NewV1("sqlserver", conn, windows)
				if err != nil {
					return fmt.Errorf("failed to create collector for host %s: %v", sqlCfg.Host, err)
				}
				defer c.Close()
				if err := c.Ping(ctx); err != nil {
					return fmt.Errorf("failed to ping host %s: %v", sqlCfg.Host, err)
				}
				return nil
			}(ctx, conn, windows)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// instanceProperties represents properties of instance.
type instanceProperties struct {
	Name          string
	Instance      string
	InstanceID    string
	ProjectID     string
	ProjectNumber string
	Zone          string
	Image         string
}

// SQLServerMetrics contains variables and methods to collect metrics for SQL Server databases.
type SQLServerMetrics struct {
	Config         *configpb.SQLServerConfiguration
	DBcenterClient databasecenter.Client
}

// CollectMetricsOnce collects metrics for SQL Server databases running on the host.
func (s *SQLServerMetrics) CollectMetricsOnce(ctx context.Context, dwActivated bool) {
	log.Logger.Info("SQLServerMetrics SQL Collection starts.")

	if err := s.sqlCollection(ctx, dwActivated); err != nil {
		log.Logger.Errorw("SQLServerMetrics SQL Collection failed", "error", err)
	}
	log.Logger.Info("SQLServerMetrics SQL Collection ends.")

	log.Logger.Info("SQLServerMetrics OS Collection starts.")
	if err := s.osCollection(ctx, dwActivated); err != nil {
		log.Logger.Errorw("SQLServerMetrics OS Collection failed", "error", err)
	}
	log.Logger.Info("SQLServerMetrics OS Collection ends.")
}

// CollectDBCenterMetricsOnce collects metrics for SQL Server databases running on the host.
func (s *SQLServerMetrics) CollectDBCenterMetricsOnce(ctx context.Context) {
	log.Logger.Info("SQLServerMetrics DBCenter Collection starts.")
	// Send metadata details to database center
	err := s.DBcenterClient.SendMetadataToDatabaseCenter(ctx, s.dbCenterMetrics(ctx))
	if err != nil {
		log.CtxLogger(ctx).Info("Unable to send information to Database Center, please refer to documentation to make sure that all prerequisites are met")
		log.CtxLogger(ctx).Debugf("Failed to send metadata to database center: %v", err)
	}
	log.Logger.Info("SQLServerMetrics DBCenter Collection ends.")
}

// sourceInstanceProperties gets the instance properties on the source machine.
func sourceInstanceProperties() instanceProperties {
	properties := metadataserver.ReadCloudPropertiesWithRetry(bo.NewConstantBackOff(30 * time.Second))
	location := string(properties.Zone[0:strings.LastIndex(properties.Zone, "-")])
	name := fmt.Sprintf("projects/%s/locations/%s", properties.ProjectID, location)
	return instanceProperties{
		Name:          name,
		ProjectID:     properties.ProjectID,
		ProjectNumber: properties.NumericProjectID,
		InstanceID:    properties.InstanceID,
		Instance:      properties.InstanceName,
		Zone:          properties.Zone,
		Image:         properties.Image,
	}
}

// // initCollection executes steps for initializing a collection.
// // The func is called at the beginning of every guest and sql collection.
func (s *SQLServerMetrics) initCollection(ctx context.Context, windows bool) (*wlm.WLM, error) {
	if s.Config.GetRemoteCollection() && !windows {
		return nil, fmt.Errorf("remote collection from a linux vm is not supported; please use a windows vm to collect on other remote machines or turn off the remote collection flag")
	}

	if len(s.Config.GetCredentialConfigurations()) == 0 {
		return nil, fmt.Errorf("empty credentials")
	}

	wlm, err := wlm.NewWorkloadManager(ctx)
	if err != nil {
		return nil, err
	}

	return wlm, nil
}

// ValidateCredCfgSQL validates if the configuration file is valid for SQL collection.
// Each CredentialConfiguration must provide valid "user_name", "secret_name" and "port_number".
// If remote collection is enabled, the following fields must be provided:
//
//	"host", "instance_id", "instance_name"
func validateCredCfgSQL(remote, windows bool, sqlCfg *sqlserverutils.SQLConfig, guestCfg *sqlserverutils.GuestConfig, instanceID, instanceName string) error {
	errMsg := "invalid value for"
	hasError := false

	if sqlCfg.Username == "" {
		errMsg = errMsg + ` "user_name"`
		hasError = true
	}
	if sqlCfg.SecretName == "" {
		errMsg = errMsg + ` "secret_name"`
		hasError = true
	}
	if sqlCfg.PortNumber == 0 {
		errMsg = errMsg + ` "port_number"`
		hasError = true
	}

	if remote {
		if sqlCfg.Host == "" {
			errMsg = errMsg + ` "host"`
			hasError = true
		}
		if guestCfg.ServerName == "" {
			errMsg = errMsg + ` "server_name"`
			hasError = true
		}
		if guestCfg.GuestUserName == "" {
			errMsg = errMsg + ` "guest_user_name"`
			hasError = true
		}
		if windows && guestCfg.GuestSecretName == "" {
			errMsg = errMsg + ` "guest_secret_name"`
			hasError = true
		}
		if instanceID == "" {
			errMsg = errMsg + ` "instance_id"`
			hasError = true
		}
		if instanceName == "" {
			errMsg = errMsg + ` "instance_name"`
			hasError = true
		}
		if !windows {
			if guestCfg.LinuxSSHPrivateKeyPath == "" {
				errMsg = errMsg + ` "linux_ssh_private_key_path"`
				hasError = true
			}
			if guestCfg.GuestPortNumber == 0 {
				errMsg = errMsg + ` "guest_port_number"`
				hasError = true
			}
		}
	}

	if hasError {
		return errors.New(errMsg)
	}
	return nil
}

// ValidateCredCfgGuest validates if the configuration file is valid for guest collection.
// If remote collection is enabled, the following fields must be provided:
// "server_name", "guest_user_name", "guest_secret_name", "instance_id", "instance_name"
func validateCredCfgGuest(remote, windows bool, guestCfg *sqlserverutils.GuestConfig, instanceID, instanceName string) error {
	errMsg := "invalid value for"
	hasError := false

	if remote {
		if guestCfg.ServerName == "" {
			errMsg = errMsg + ` "server_name"`
			hasError = true
		}
		if guestCfg.GuestUserName == "" {
			errMsg = errMsg + ` "guest_user_name"`
			hasError = true
		}
		if windows && guestCfg.GuestSecretName == "" {
			errMsg = errMsg + ` "guest_secret_name"`
			hasError = true
		}
		if instanceID == "" {
			errMsg = errMsg + ` "instance_id"`
			hasError = true
		}
		if instanceName == "" {
			errMsg = errMsg + ` "instance_name"`
			hasError = true
		}
		if !windows {
			if guestCfg.LinuxSSHPrivateKeyPath == "" {
				errMsg = errMsg + ` "linux_ssh_private_key_path"`
				hasError = true
			}
			if guestCfg.GuestPortNumber == 0 {
				errMsg = errMsg + ` "guest_port_number"`
				hasError = true
			}
		}
	}

	if hasError {
		return errors.New(errMsg)
	}
	return nil
}

// instanceNameRegexp matches a SQL Server instance name in a "host\instance" server value.
var instanceNameRegexp = regexp.MustCompile(`^[A-Za-z0-9_$#]+$`)

// hostNameRegexp matches a DNS or NetBIOS host name.
var hostNameRegexp = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// isWellFormedSQLHost reports whether target is a host name, an IP address or
// a local alias understood by the SQL Server driver, optionally followed by
// "\instance". Whitespace and connection string or URL delimiters are rejected.
func isWellFormedSQLHost(target string) bool {
	host, instance, hasInstance := strings.Cut(target, `\`)
	if hasInstance && !instanceNameRegexp.MatchString(instance) {
		return false
	}
	switch strings.ToLower(host) {
	case "", ".", "(local)":
		return true
	}
	return net.ParseIP(host) != nil || hostNameRegexp.MatchString(host)
}

// checkSQLTarget validates the SQL connection target. It must be called before
// the secret for the target is read.
func (s *SQLServerMetrics) checkSQLTarget(sqlCfg *sqlserverutils.SQLConfig) error {
	// Remote collection is only supported from a Windows VM.
	remote := s.Config.GetRemoteCollection() && runtime.GOOS == "windows"
	hostname, err := os.Hostname()
	if err != nil {
		log.Logger.Warnw("Failed to get hostname, only loopback and local IP addresses are accepted as SQL hosts", "error", err)
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		log.Logger.Warnw("Failed to get interface addresses, only loopback and the local hostname are accepted as SQL hosts", "error", err)
	}
	return validateSQLTarget(remote, sqlCfg, hostname, addrs)
}

// validateSQLTarget returns an error if the SQL connection target is invalid.
//
// The host must always be well formed. Unless remote collection is in effect,
// it must also be local to this VM.
func validateSQLTarget(remote bool, sqlCfg *sqlserverutils.SQLConfig, hostname string, addrs []net.Addr) error {
	if !isWellFormedSQLHost(sqlCfg.Host) {
		return fmt.Errorf(`invalid value for "host": %q is not a host name or an IP address, optionally followed by "\instance"`, sqlCfg.Host)
	}
	if remote {
		return nil
	}
	if !isLocalHost(sqlCfg.Host, hostname, addrs) {
		return fmt.Errorf(`invalid value for "host": %q is not local to this VM; local collection only connects to localhost, the VM's hostname, or one of its IP addresses`, sqlCfg.Host)
	}
	return nil
}

// sqlConnectionURL returns the connection string for sqlCfg as a sqlserver://
// URL.
//
// Every value is encoded as a URL component, so a delimiter in the host, the
// username or the password cannot add or override a connection property. The
// line ending that often trails a Secret Manager secret is not part of the
// password and is dropped.
func sqlConnectionURL(sqlCfg *sqlserverutils.SQLConfig, password string) string {
	host, instance, _ := strings.Cut(sqlCfg.Host, `\`)
	switch strings.ToLower(host) {
	case "", ".", "(local)":
		host = "localhost"
	}
	u := &url.URL{
		Scheme: "sqlserver",
		User:   url.UserPassword(sqlCfg.Username, strings.TrimRight(password, "\r\n")),
		Host:   net.JoinHostPort(host, strconv.Itoa(int(sqlCfg.PortNumber))),
	}
	if instance != "" {
		u.Path = "/" + instance
	}
	q := url.Values{}
	// Require encryption so that the driver fails the connection when the
	// server does not negotiate TLS, rather than sending the login in plaintext.
	q.Set("encrypt", "true")
	q.Set("trustservercertificate", "true")
	u.RawQuery = q.Encode()
	return u.String()
}

// isLocalHost reports whether host, optionally followed by "\instance", refers
// to this machine.
//
// The match is literal and no name resolution is done: host must be a local
// alias understood by the SQL Server driver, a loopback IP address, an IP
// address in addrs, or hostname (fully qualified or its first label).
func isLocalHost(host, hostname string, addrs []net.Addr) bool {
	host, instance, hasInstance := strings.Cut(host, `\`)
	if hasInstance && !instanceNameRegexp.MatchString(instance) {
		return false
	}
	switch strings.ToLower(host) {
	case "", ".", "(local)", "localhost":
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() {
			return true
		}
		for _, addr := range addrs {
			switch a := addr.(type) {
			case *net.IPNet:
				if a.IP.Equal(ip) {
					return true
				}
			case *net.IPAddr:
				if a.IP.Equal(ip) {
					return true
				}
			}
		}
		return false
	}
	if hostname == "" {
		return false
	}
	shortName, _, _ := strings.Cut(hostname, ".")
	return strings.EqualFold(host, hostname) || strings.EqualFold(host, shortName)
}

// secretValue gets secret value from Secret Manager.
func secretValue(ctx context.Context, projectID string, secretName string) (string, error) {
	gceClient, err := gce.NewGCEClient(ctx)
	if err != nil {
		return "", err
	}
	return gceClient.GetSecret(ctx, projectID, secretName)
}

// updateCollectedData constructs writeinsightrequest from given collected details.
// The func will be called by both guest and sql collections.
func updateCollectedData(wlmService wlm.WorkloadManagerService, sourceProps, targetProps instanceProperties, details []sqlserverutils.MetricDetails) {
	sqlservervalidation := wlm.InitializeSQLServerValidation(sourceProps.ProjectID, targetProps.Instance)
	sqlservervalidation = wlm.UpdateValidationDetails(sqlservervalidation, details)
	writeInsightRequest := wlm.InitializeWriteInsightRequest(sqlservervalidation, targetProps.InstanceID)
	writeInsightRequest.Insight.SentTime = time.Now().Format(time.RFC3339)
	// update wlmService.Request to writeInsightRequest
	wlmService.UpdateRequest(writeInsightRequest)
}

// sendRequestToWLM sends request to workloadmanager.
func sendRequestToWLM(ctx context.Context, wlmService wlm.WorkloadManagerService, location string, retries int32, retryFrequency time.Duration) {
	sendRequest := func(ctx context.Context) error {
		if _, err := wlmService.SendRequest(location); err != nil {
			return err
		}
		return nil
	}
	if err := retry.Do(ctx, retry.WithMaxRetries(uint64(retries), retry.NewConstant(retryFrequency)), sendRequest); err != nil {
		log.Logger.Errorw("Failed to retry sending request to workload manager", "error", err)
	}
}

// addPhysicalDriveLocal starts physical drive to physical path mapping
func addPhysicalDriveLocal(ctx context.Context, details []sqlserverutils.MetricDetails, windows bool) {
	for _, detail := range details {
		if detail.Name != "DB_LOG_DISK_SEPARATION" {
			continue
		}
		for _, field := range detail.Fields {
			physicalPath, pathExists := field["physical_name"]
			if !pathExists {
				log.Logger.Warn("physical_name field for DB_LOG_DISK_SEPARATION does not exist")
				continue
			}
			field["physical_drive"] = getPhysicalDriveFromPath(physicalPath, windows)
		}
	}
}

// getPhysicalDriveFromPath gets the physical drive associated with a file path for linux and windows env
func getPhysicalDriveFromPath(path string, windows bool) string {
	if path == "" {
		return "unknown"
	}
	// disk label is not implemented for windows, so we use the drive letter instead
	if windows {
		mapping := strings.Split(path, `:`)
		if len(mapping) <= 1 {
			log.Logger.Warn("Couldn't find windows drive associated with the physical path name.")
			return "unknown"
		}
		return mapping[0]
	}

	label, err := disk.Label(path)
	if err != nil {
		log.Logger.Warnf("Failed to get disk label for path %s. error: %v", path, err)
		return "unknown"
	}
	return label
}

// sqlConfigFromCredential.
func sqlConfigFromCredential(cred *configpb.SQLServerConfiguration_CredentialConfiguration) []*sqlserverutils.SQLConfig {
	var sqlConfigs []*sqlserverutils.SQLConfig
	for _, sqlCfg := range cred.GetConnectionParameters() {
		sqlConfigs = append(sqlConfigs, &sqlserverutils.SQLConfig{
			Host:       sqlCfg.GetHost(),
			Username:   sqlCfg.GetUsername(),
			SecretName: sqlCfg.GetSecret().GetSecretName(),
			PortNumber: sqlCfg.GetPort(),
			ProjectID:  sqlCfg.GetSecret().GetProjectId(),
		})
	}
	return sqlConfigs
}

// guestConfigFromCredential.
func guestConfigFromCredential(cred *configpb.SQLServerConfiguration_CredentialConfiguration) *sqlserverutils.GuestConfig {
	switch cred.GetGuestConfigurations().(type) {
	case *configpb.SQLServerConfiguration_CredentialConfiguration_RemoteWin:
		return &sqlserverutils.GuestConfig{
			ServerName:      cred.GetRemoteWin().GetConnectionParameters().GetHost(),
			GuestUserName:   cred.GetRemoteWin().GetConnectionParameters().GetUsername(),
			GuestSecretName: cred.GetRemoteWin().GetConnectionParameters().GetSecret().GetSecretName(),
			ProjectID:       cred.GetRemoteWin().GetConnectionParameters().GetSecret().GetProjectId(),
		}
	case *configpb.SQLServerConfiguration_CredentialConfiguration_RemoteLinux:
		return &sqlserverutils.GuestConfig{
			ServerName:             cred.GetRemoteLinux().GetConnectionParameters().GetHost(),
			GuestUserName:          cred.GetRemoteLinux().GetConnectionParameters().GetUsername(),
			GuestPortNumber:        cred.GetRemoteLinux().GetConnectionParameters().GetPort(),
			LinuxRemote:            true,
			LinuxSSHPrivateKeyPath: cred.GetRemoteLinux().GetLinuxSshPrivateKeyPath(),
			ProjectID:              cred.GetRemoteLinux().GetConnectionParameters().GetSecret().GetProjectId(),
		}
	}
	return &sqlserverutils.GuestConfig{}
}
