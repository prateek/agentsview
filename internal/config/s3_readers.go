package config

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"go.kenn.io/agentsview/internal/environ"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/pathutil"
)

// S3Reader follows one versioned raw archive. The name is the local session
// namespace, so it must remain distinct from other ingestion routes.
type S3Reader struct {
	Name              string `toml:"name"`
	Bucket            string `toml:"bucket"`
	Endpoint          string `toml:"endpoint"`
	Region            string `toml:"region"`
	CredentialsPrefix string `toml:"credentials_prefix"`
	KeyFile           string `toml:"key_file"`
	Checkpoint        string `toml:"checkpoint"`
	AllowPlaintext    bool   `toml:"allow_plaintext"`
	AllowInsecureHTTP bool   `toml:"allow_insecure_http"`
	env               environ.Env
}

var (
	readerLabel      = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	credentialPrefix = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)
)

// Credentials resolves only this subscription's variables at connection time.
// A missing credential must not prevent offline access to the local index.
func (r S3Reader) Credentials() (id, secret, token string) {
	return r.env.Get(r.CredentialsPrefix + "AWS_ACCESS_KEY_ID"),
		r.env.Get(r.CredentialsPrefix + "AWS_SECRET_ACCESS_KEY"),
		r.env.Get(r.CredentialsPrefix + "AWS_SESSION_TOKEN")
}

// Normalize validates the subscription without opening any file or bucket.
func (r S3Reader) Normalize() (S3Reader, error) {
	if !readerLabel.MatchString(r.Name) || isReservedMirrorTargetName(r.Name) || r.Name == "localhost" ||
		r.Name == "hosted" || ValidateInstallationID(r.Name) == nil {
		return r, errors.New("invalid or reserved S3 reader name")
	}
	if len(r.Bucket) < 3 || !readerLabel.MatchString(r.Bucket) {
		return r, errors.New("invalid S3 reader bucket")
	}
	u, err := url.Parse(r.Endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawPath != "" || strings.HasSuffix(u.Host, ":") ||
		(u.Path != "" && u.Path != "/") || u.ForceQuery || u.RawQuery != "" || strings.Contains(r.Endpoint, "#") {
		return r, errors.New("S3 reader endpoint must be a bare URL")
	}
	loopback := u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
	if (r.AllowInsecureHTTP && (!loopback || u.Scheme != "http")) || (!r.AllowInsecureHTTP && u.Scheme != "https") {
		return r, errors.New("S3 reader endpoint requires HTTPS except for explicit loopback HTTP tests")
	}
	u.Host = strings.ToLower(u.Host)
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return r, errors.New("invalid S3 reader endpoint port")
		}
		u.Host = strings.TrimSuffix(u.Host, ":"+port)
		defaultPort := u.Scheme == "https" && n == 443 || u.Scheme == "http" && n == 80
		if !defaultPort {
			u.Host += ":" + strconv.FormatUint(n, 10)
		}
	}
	u.Path = ""
	r.Endpoint = u.String()
	if r.Region != "" && !readerLabel.MatchString(r.Region) {
		return r, errors.New("invalid S3 reader region")
	}
	if r.CredentialsPrefix != "" && !credentialPrefix.MatchString(r.CredentialsPrefix) {
		return r, errors.New("invalid S3 reader credentials_prefix")
	}
	if (r.KeyFile != "") == r.AllowPlaintext {
		return r, errors.New("S3 reader requires either key_file or allow_plaintext = true")
	}
	if r.Checkpoint != "" && r.KeyFile == "" {
		return r, errors.New("S3 reader checkpoint requires a key_file")
	}
	for _, path := range []*string{&r.KeyFile, &r.Checkpoint} {
		if strings.TrimSpace(*path) != *path || strings.ContainsRune(*path, '\x00') {
			return r, errors.New("invalid S3 reader key_file or checkpoint path")
		}
		*path, err = pathutil.ExpandHomeIn(r.env, *path)
		if err != nil {
			return r, err
		}
	}
	return r, nil
}

func (c *Config) normalizeS3Readers() error {
	if len(c.S3Readers) == 0 {
		return nil
	}
	names := map[string]bool{strings.ToLower(c.LocalMachineName): true}
	for _, h := range c.RemoteHosts {
		names[strings.ToLower(h.Host)] = true
	}
	for _, source := range c.sessionSourceConfigs {
		if source.Machine != nil {
			names[strings.ToLower(strings.TrimSpace(*source.Machine))] = true
		}
	}
	for agent, roots := range c.AgentDirs {
		for _, root := range roots {
			root = canonicalS3Scheme(strings.TrimSpace(root))
			if strings.HasPrefix(root, "s3://") {
				names[strings.ToLower(parser.S3MachineFromRoot(root, agent))] = true
			}
		}
	}
	destinations := make(map[string]bool)
	for i, entry := range c.S3Readers {
		entry.env = c.env
		r, err := entry.Normalize()
		if err != nil {
			return fmt.Errorf("s3_readers entry %d: %w", i+1, err)
		}
		if names[r.Name] {
			return fmt.Errorf("duplicate or conflicting S3 reader name %q", r.Name)
		}
		dest := r.Endpoint + "/" + r.Bucket
		if destinations[dest] {
			return fmt.Errorf("duplicate S3 reader destination for %q", r.Name)
		}
		names[r.Name], destinations[dest] = true, true
		c.S3Readers[i] = r
	}
	return nil
}
