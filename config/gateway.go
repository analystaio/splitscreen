package config

import (
	"net/url"
	"path/filepath"
	"strings"
	"time"
	// Schedules name IANA zones, and a minimal host may have no zoneinfo.
	_ "time/tzdata"

	"github.com/analystaio/splitscreen/protocol"
)

// Gateway holds settings for the control plane itself.
type Gateway struct {
	// Listen is the runner-facing WebSocket address. Bind to a private address:
	// nothing on the public internet should be able to open this socket.
	Listen string `yaml:"listen"`
	TLS    TLS    `yaml:"tls"`

	// Store is the SQLite path. Losing it costs the audit log and routing
	// state, not any live session — those live on the runners.
	Store string `yaml:"store"`

	// SecretsDir is a directory of one-file-per-secret, layered over the
	// environment. Must not be group- or world-readable.
	SecretsDir string `yaml:"secrets_dir"`

	// SecretsSSM reads secrets from AWS Parameter Store using the host's own
	// IAM identity, so there is no bootstrap secret on the gateway and every
	// read is attributable.
	SecretsSSM SecretsSSM `yaml:"secrets_ssm"`

	Slack Slack `yaml:"slack"`
	Forge Forge `yaml:"forge"`

	// StreamInterval is how often a turn's output is pushed to the surface —
	// appended to a native stream, or written over the message on the fallback
	// path. Consolidating every runner onto one chat app means one rate-limit
	// bucket, so this is a real control and not a cosmetic one.
	StreamInterval Duration `yaml:"stream_interval"`

	// Heartbeat is the ping period; a runner is degraded after two missed and
	// disconnected after five.
	Heartbeat Duration `yaml:"heartbeat"`

	// QueueLimit bounds per-runner offline queueing.
	QueueLimit int `yaml:"queue_limit"`

	// SecretExpiryWarning is how far ahead to warn about expiring credentials,
	// so a mandatory rotation is a calendar item rather than an outage.
	SecretExpiryWarning Duration `yaml:"secret_expiry_warning"`

	// Timezone is the IANA zone a schedule runs in when whoever asked for it
	// did not name one. Defaults to UTC.
	Timezone string `yaml:"timezone"`

	// Telemetry exports a record of every finished turn over OTLP. Off unless
	// an endpoint is set.
	Telemetry Telemetry `yaml:"telemetry"`

	// Vault, Intake and Egress make up the secrets broker: people hand the
	// gateway API keys through a one-time link, and agents use them through
	// their runner's egress proxy without ever seeing them. See
	// docs/secrets-broker.md. Off unless vault.key_secret is set.
	Vault  Vault  `yaml:"vault"`
	Intake Intake `yaml:"intake"`
	Egress Egress `yaml:"egress"`
}

// Vault holds the key that encrypts stored secrets.
type Vault struct {
	// KeySecret names a secret in the gateway's own backend holding 32 random
	// bytes, base64. A copy of the store without it reveals nothing.
	KeySecret string `yaml:"key_secret"`
}

// Enabled reports whether the vault is configured.
func (v Vault) Enabled() bool { return v.KeySecret != "" }

// Intake modes: how people reach the page where they paste a key.
const (
	// IntakeLinkOnly trusts the one-time link alone: single use, short-lived,
	// and sent privately to the person who asked.
	IntakeLinkOnly = "link-only"
	// IntakeTailnet expects the page behind `tailscale serve`, and also
	// requires the Tailscale-User-Login header to be the person the link was
	// made for (see Config.People).
	IntakeTailnet = "tailnet"
)

// Intake is the page where a person pastes a secret.
type Intake struct {
	// Listen is the intake page's own address, separate from the runner
	// endpoint. Bind to loopback and put the reachability layer (tailscale
	// serve, an access proxy) in front. Empty disables intake.
	Listen string `yaml:"listen"`
	// PublicURL is where people reach Listen, e.g.
	// "https://gateway.example.ts.net:8444". Links are built from it.
	PublicURL string `yaml:"public_url"`
	Mode      string `yaml:"mode"`
	// LinkTTL bounds how long a link works. Default 15m.
	LinkTTL Duration `yaml:"link_ttl"`
}

// Enabled reports whether the intake page is configured.
func (i Intake) Enabled() bool { return i.Listen != "" }

// Egress bounds the calls the gateway makes for runners.
type Egress struct {
	// Timeout per upstream call. Default 60s, at most 10m
	// (protocol.MaxEgressTimeout).
	Timeout Duration `yaml:"timeout"`
	// DenyHosts are always refused, whatever a secret allows: cloud metadata
	// endpoints by default, so a mistaken host can never reach them.
	DenyHosts []string `yaml:"deny_hosts"`
}

// DefaultEgressDenyHosts are refused even when DenyHosts is set.
var DefaultEgressDenyHosts = []string{"169.254.169.254", "metadata.google.internal", "metadata", "fd00:ec2::254"}

// Telemetry configures the OTLP export of turn records: one log record per
// finished turn, carrying where it happened, who asked, which runner answered,
// how it ended, and its usage. The audit log stays the system of record; this
// is a copy for tools that cannot read SQLite on the gateway host.
//
// Read on every turn, so a config reload switches it.
type Telemetry struct {
	// LogsEndpoint is a full OTLP/HTTP logs URL, e.g.
	// "http://127.0.0.1:4318/v1/logs" for a collector on the gateway host.
	// Records are sent as OTLP JSON. Empty disables the export.
	LogsEndpoint string `yaml:"logs_endpoint"`

	// Headers are sent with every request, as header name -> secret name, for
	// backends that authenticate the sender. Values never appear in this file.
	// Not in SecretRefs on purpose: a missing one is logged at send time and
	// never fatal, since losing the export must not take the gateway down.
	Headers map[string]string `yaml:"headers"`

	// IncludeText adds the message that started the turn and the answer the
	// runner gave. Off by default: with it on, everything said to every runner
	// leaves the gateway, so the destination needs the same care as the chat
	// workspace itself.
	IncludeText bool `yaml:"include_text"`

	// MaxTextBytes bounds each of the two text attributes. Longer text is cut
	// at a UTF-8 boundary and marked as truncated.
	MaxTextBytes int `yaml:"max_text_bytes"`
}

// Enabled reports whether turn records are exported at all.
func (t Telemetry) Enabled() bool { return t.LogsEndpoint != "" }

type TLS struct {
	Cert string `yaml:"cert"`
	Key  string `yaml:"key"`
}

type SecretsSSM struct {
	// Prefix is the parameter path secrets live under, e.g. "/splitscreen".
	// Empty disables the backend.
	Prefix string `yaml:"prefix"`
	Region string `yaml:"region"`
	// CacheTTL bounds staleness. Authentication resolves a secret on every
	// runner connection, so an uncached backend would put an API call in the
	// reconnect path of a flapping runner.
	CacheTTL Duration `yaml:"cache_ttl"`
}

type Slack struct {
	// Secret names for the tokens. Values never appear in this file.
	BotTokenSecret string `yaml:"bot_token_secret"`
	AppTokenSecret string `yaml:"app_token_secret"`
	// NativeStop uses Slack's own stop button on a working thread instead of
	// posting a Stop control. It needs the app subscribed to the
	// agent_session_stopped event; without that, Slack shows the button but
	// answers a press with "stopping not available for this agent". Read on
	// every turn, so a config reload switches it.
	NativeStop bool `yaml:"native_stop"`
	// SingleMessage keeps a whole turn in one message that is posted as soon
	// as the turn starts and edited as it runs, with the steps, the answer and
	// the Stop button together. Without it a turn uses Slack's streaming
	// methods, which type prose in but end a message after ten minutes, so a
	// long turn becomes a run of messages with the Stop button in another.
	// Read on every turn, so a config reload switches it.
	SingleMessage bool `yaml:"single_message"`
}

const (
	ForgeGitHubApp = "github-app"
	ForgeStatic    = "static-token"
)

type Forge struct {
	Kind           string `yaml:"kind"`
	AppID          string `yaml:"app_id"`
	InstallationID string `yaml:"installation_id"`
	KeyFile        string `yaml:"key_file"`
	// TokenSecret names a personal access token for the static-token kind.
	TokenSecret string `yaml:"token_secret"`
	Username    string `yaml:"username"`
}

// MCPServer declares one MCP server available to runners.
//
// "local" servers run on the runner: they need its filesystem and hold no
// shared credential. "proxied" servers run through the gateway: they need a
// credential, so the runner never sees them directly.
type MCPServer struct {
	Kind    string            `yaml:"kind"`
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`

	URL  string `yaml:"url"`
	Auth string `yaml:"auth"`
	User string `yaml:"user"`
	// Secret names the credential in the secret backend. The value is resolved
	// at call time and stays on the gateway.
	Secret string   `yaml:"secret"`
	Deny   []string `yaml:"deny"`
}

const (
	MCPLocal   = "local"
	MCPProxied = "proxied"
	// MCPSurface is a set of tools the gateway implements itself on the chat
	// surface, with the credential it already holds. There is nothing to point
	// at: no command, url or secret.
	MCPSurface = "surface"
)

// Defaults for gateway settings that have a sensible one.
const (
	DefaultListen              = "127.0.0.1:8443"
	DefaultStore               = "splitscreen.db"
	DefaultStreamInterval      = 700 // milliseconds
	DefaultHeartbeatSeconds    = 20  // seconds
	DefaultQueueLimit          = 100 // messages per runner
	DefaultExpiryWarningHours  = 14 * 24
	DefaultPermissionTimeoutMS = 15 * 60 * 1000
	DefaultTimezone            = "UTC"
	DefaultTelemetryTextBytes  = 32 * 1024
)

func (c *Config) applyGatewayDefaults() {
	g := &c.Gateway
	if g.Listen == "" {
		g.Listen = DefaultListen
	}
	if g.Store == "" {
		g.Store = DefaultStore
	}
	if g.StreamInterval == 0 {
		g.StreamInterval = Duration(DefaultStreamInterval) * Duration(1_000_000)
	}
	if g.Heartbeat == 0 {
		g.Heartbeat = Duration(DefaultHeartbeatSeconds) * Duration(1_000_000_000)
	}
	if g.QueueLimit == 0 {
		g.QueueLimit = DefaultQueueLimit
	}
	if g.SecretExpiryWarning == 0 {
		g.SecretExpiryWarning = Duration(DefaultExpiryWarningHours) * Duration(3_600_000_000_000)
	}
	if g.Timezone == "" {
		g.Timezone = DefaultTimezone
	}
	if g.Telemetry.MaxTextBytes == 0 {
		g.Telemetry.MaxTextBytes = DefaultTelemetryTextBytes
	}
	if g.Forge.Kind == "" && (g.Forge.AppID != "" || g.Forge.KeyFile != "") {
		g.Forge.Kind = ForgeGitHubApp
	}
	if g.Intake.Mode == "" {
		g.Intake.Mode = IntakeLinkOnly
	}
	if g.Intake.LinkTTL == 0 {
		g.Intake.LinkTTL = Duration(15 * time.Minute)
	}
	if g.Egress.Timeout == 0 {
		g.Egress.Timeout = Duration(60 * time.Second)
	}
}

func (c *Config) validateGateway(p *problems) {
	g := c.Gateway

	if g.TLS.Cert != "" || g.TLS.Key != "" {
		if g.TLS.Cert == "" || g.TLS.Key == "" {
			p.addf("gateway.tls: cert and key must be set together")
		}
	}
	if g.SecretsDir != "" && !filepath.IsAbs(g.SecretsDir) {
		p.addf("gateway.secrets_dir %q must be an absolute path", g.SecretsDir)
	}
	if pfx := g.SecretsSSM.Prefix; pfx != "" && !strings.HasPrefix(pfx, "/") {
		p.addf("gateway.secrets_ssm.prefix %q must be an absolute parameter path", pfx)
	}
	if g.Heartbeat.Duration() <= 0 {
		p.addf("gateway.heartbeat must be positive")
	}
	if g.StreamInterval.Duration() <= 0 {
		p.addf("gateway.stream_interval must be positive")
	}
	if g.QueueLimit < 0 {
		p.addf("gateway.queue_limit must not be negative")
	}
	if _, err := time.LoadLocation(g.Timezone); err != nil || g.Timezone == "Local" {
		p.addf("gateway.timezone %q is not an IANA time zone name", g.Timezone)
	}
	validateTelemetry(g.Telemetry, p)
	c.validateBroker(p)

	switch g.Forge.Kind {
	case "":
	case ForgeGitHubApp:
		if g.Forge.AppID == "" || g.Forge.InstallationID == "" || g.Forge.KeyFile == "" {
			p.addf("gateway.forge: kind %s requires app_id, installation_id, and key_file", ForgeGitHubApp)
		}
	case ForgeStatic:
		if g.Forge.TokenSecret == "" {
			p.addf("gateway.forge: kind %s requires token_secret", ForgeStatic)
		}
	default:
		p.addf("gateway.forge: unknown kind %q", g.Forge.Kind)
	}
}

func (c *Config) validateMCP(p *problems) {
	for name, s := range c.MCP {
		if s == nil {
			p.addf("mcp %q: empty definition", name)
			continue
		}
		if strings.TrimSpace(name) == "" {
			p.addf("mcp: server with an empty name")
		}
		switch s.Kind {
		case MCPLocal:
			if s.Command == "" {
				p.addf("mcp %q: local servers require a command", name)
			}
			if s.URL != "" || s.Secret != "" {
				p.addf("mcp %q: local servers must not declare url or secret — a credentialed server belongs on the gateway", name)
			}
		case MCPProxied:
			if s.URL == "" {
				p.addf("mcp %q: proxied servers require a url", name)
			}
			if s.Command != "" {
				p.addf("mcp %q: proxied servers must not declare a command — the runner never executes them", name)
			}
			switch s.Auth {
			case "", "none":
			case "bearer":
				if s.Secret == "" {
					p.addf("mcp %q: bearer auth requires a secret", name)
				}
			case "basic":
				if s.Secret == "" || s.User == "" {
					p.addf("mcp %q: basic auth requires user and secret", name)
				}
			default:
				p.addf("mcp %q: unknown auth %q", name, s.Auth)
			}
		case MCPSurface:
			if s.Command != "" || s.URL != "" || s.Secret != "" {
				p.addf("mcp %q: surface servers run inside the gateway and take no command, url or secret", name)
			}
		default:
			p.addf("mcp %q: kind must be %q, %q or %q, got %q", name, MCPLocal, MCPProxied, MCPSurface, s.Kind)
		}
	}

	// Bundles may only reference servers that exist.
	for bname, b := range c.Bundles {
		if b == nil {
			continue
		}
		for _, ref := range b.MCP {
			if _, ok := c.MCP[ref]; !ok {
				p.addf("bundle %q: references unknown mcp server %q", bname, ref)
			}
		}
	}
}

// ProxiedServers returns the subset of MCP servers the gateway executes.
func (c *Config) ProxiedServers() []string {
	var out []string
	for name, s := range c.MCP {
		if s != nil && s.Kind == MCPProxied {
			out = append(out, name)
		}
	}
	return out
}

// SecretRefs lists every secret name the config expects to resolve, so startup
// can fail loudly on a missing one rather than at first use.
// RunnerTokenSecrets maps each runner enrollment secret to the runner that
// authenticates with it. These are per-runner by nature: a missing one means
// that runner cannot connect, not that the gateway cannot run.
func (c *Config) RunnerTokenSecrets() map[string]string {
	out := map[string]string{}
	for name, r := range c.Runners {
		if r != nil {
			out[r.EffectiveTokenSecret(name)] = name
		}
	}
	return out
}

// SecretRefs lists every secret the config references.
func (c *Config) SecretRefs() []string {
	seen := map[string]bool{}
	add := func(n string) {
		if n != "" && !seen[n] {
			seen[n] = true
		}
	}
	add(c.Gateway.Slack.BotTokenSecret)
	add(c.Gateway.Slack.AppTokenSecret)
	add(c.Gateway.Forge.TokenSecret)
	add(c.Gateway.Vault.KeySecret)
	for name, r := range c.Runners {
		if r == nil {
			continue
		}
		add(r.EffectiveTokenSecret(name))
		add(r.HarnessSecret)
	}
	for _, s := range c.MCP {
		if s != nil {
			add(s.Secret)
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	return out
}

func validateTelemetry(t Telemetry, p *problems) {
	if t.LogsEndpoint != "" {
		u, err := url.Parse(t.LogsEndpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			p.addf("gateway.telemetry.logs_endpoint %q must be an http or https URL", t.LogsEndpoint)
		}
	} else if t.IncludeText || len(t.Headers) > 0 {
		p.warnf("gateway.telemetry: settings are present but logs_endpoint is empty, so nothing is exported")
	}
	for h, sec := range t.Headers {
		if strings.TrimSpace(h) == "" || strings.ContainsAny(h, " :\r\n") {
			p.addf("gateway.telemetry.headers: %q is not a valid header name", h)
		}
		if sec == "" {
			p.addf("gateway.telemetry.headers.%s: needs a secret name", h)
		}
	}
	if t.MaxTextBytes < 0 {
		p.addf("gateway.telemetry.max_text_bytes must not be negative")
	}
}

func (c *Config) validateBroker(p *problems) {
	g := c.Gateway
	if g.Intake.Enabled() {
		if !g.Vault.Enabled() {
			p.addf("gateway.intake needs gateway.vault.key_secret: intake stores what people paste")
		}
		u, err := url.Parse(g.Intake.PublicURL)
		if err != nil || u.Scheme != "https" || u.Host == "" {
			p.addf("gateway.intake.public_url %q must be an https URL: links carry a one-time secret", g.Intake.PublicURL)
		}
		switch g.Intake.Mode {
		case IntakeLinkOnly:
		case IntakeTailnet:
			if len(c.People) == 0 {
				p.warnf("gateway.intake.mode is tailnet but people is empty: every submission will be refused")
			}
		default:
			p.addf("gateway.intake.mode %q: want %q or %q", g.Intake.Mode, IntakeLinkOnly, IntakeTailnet)
		}
		if g.Intake.LinkTTL.Duration() <= 0 || g.Intake.LinkTTL.Duration() > 24*time.Hour {
			p.addf("gateway.intake.link_ttl must be between 0 and 24h")
		}
	}
	if g.Egress.Timeout.Duration() <= 0 || g.Egress.Timeout.Duration() > protocol.MaxEgressTimeout {
		p.addf("gateway.egress.timeout must be between 0 and %s", protocol.MaxEgressTimeout)
	}
	for name, r := range c.Runners {
		if r != nil && r.Egress && !g.Vault.Enabled() {
			p.addf("runner %q: egress needs gateway.vault.key_secret", name)
		}
	}
	for id, person := range c.People {
		if id == "" || person.Tailnet == "" {
			p.addf("people: every entry needs a user id and a tailnet login")
		}
	}
}
