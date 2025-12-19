# confd Project Overview

## What is confd?

**confd** is a lightweight configuration management tool that helps you keep local configuration files synchronized with data stored in distributed key-value stores, environment variables, or other backends. It's designed to be simple, reliable, and focused on doing one thing well: managing configuration files dynamically.

Think of confd as a bridge between your configuration data (stored in places like etcd, Consul, Vault, etc.) and your application's configuration files. When the data changes in your backend store, confd can automatically regenerate configuration files and reload your applications.

## Why Use confd?

### The Problem It Solves

Modern distributed applications often need to:
- Dynamically update configuration without redeploying
- Share configuration across multiple services
- Store configuration centrally for consistency
- React to configuration changes in real-time
- Manage secrets securely

Traditional approaches require manual file editing, custom scripts, or complex orchestration. confd provides a standardized, declarative way to solve these challenges.

### Key Benefits

1. **Declarative Configuration**: Define templates and resource mappings in simple TOML files
2. **Multiple Backend Support**: Works with etcd, Consul, Vault, Redis, DynamoDB, Zookeeper, AWS SSM, and more
3. **Template-Based**: Uses Go's powerful text/template system for flexible configuration generation
4. **Automatic Reloading**: Can automatically restart or reload applications when configuration changes
5. **Lightweight**: Single binary with no external dependencies
6. **Watch Mode**: Monitors backends for changes and updates files in real-time
7. **One-time Mode**: Can run once and exit (useful for container initialization)

## Architecture and How It Works

### Core Components

```
┌─────────────────────────────────────────────────────────────┐
│                         confd                                │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────┐      ┌────────────────┐                   │
│  │   Backend    │─────▶│   Template     │                   │
│  │   Client     │      │   Engine       │                   │
│  └──────────────┘      └────────────────┘                   │
│         │                      │                             │
│         ▼                      ▼                             │
│  ┌──────────────┐      ┌────────────────┐                   │
│  │  Key/Value   │      │  Rendered      │                   │
│  │  Store       │      │  Config File   │                   │
│  └──────────────┘      └────────────────┘                   │
│                               │                              │
│                               ▼                              │
│                        ┌────────────────┐                    │
│                        │  Check & Reload│                    │
│                        │  Commands      │                    │
│                        └────────────────┘                    │
└─────────────────────────────────────────────────────────────┘
```

### The Workflow

1. **Backend Connection**: confd connects to your chosen backend (etcd, Consul, etc.)
2. **Key Retrieval**: It fetches values for specified keys from the backend
3. **Template Processing**: Values are injected into Go templates to generate configuration files
4. **File Writing**: Generated configurations are written to specified destination files
5. **Validation** (optional): A check command validates the new configuration
6. **Reload** (optional): A reload command restarts or reloads the application
7. **Watch** (optional): In watch mode, confd monitors for changes and repeats the process

### Operating Modes

**One-time Mode** (`-onetime`):
- Runs once and exits
- Perfect for container initialization
- Ideal for CI/CD pipelines

**Interval Mode** (default):
- Polls backend at regular intervals (default: 600 seconds)
- Updates configuration when changes are detected
- Good for systems without watch support

**Watch Mode** (`-watch`):
- Real-time monitoring of backend changes
- Immediate updates when data changes
- Most efficient for responsive configuration updates

## Supported Backends

confd supports a wide variety of backends, making it flexible for different infrastructure setups:

### Key-Value Stores
- **etcd** / **etcdv3**: Distributed, reliable key-value store (default backend)
- **Consul**: Service discovery and configuration
- **Redis**: In-memory data structure store
- **Zookeeper**: Distributed coordination service

### Cloud Services
- **AWS SSM Parameter Store**: AWS Systems Manager Parameter Store
- **DynamoDB**: AWS NoSQL database service

### Secret Management
- **Vault**: HashiCorp Vault for secrets management

### Other Backends
- **Environment Variables**: Simple local configuration
- **File**: YAML/JSON file backend for local development
- **Rancher**: Rancher metadata service

## Configuration Structure

confd uses three main configuration components:

### 1. Global Configuration (`/etc/confd/confd.toml`)

Optional TOML file for global settings like backend nodes, authentication, logging, etc.

```toml
backend = "etcd"
confdir = "/etc/confd"
interval = 600
nodes = [
  "http://127.0.0.1:2379",
]
watch = true
```

### 2. Template Resources (`/etc/confd/conf.d/*.toml`)

Define which configuration files to generate and which keys to watch:

```toml
[template]
src = "nginx.conf.tmpl"
dest = "/etc/nginx/nginx.conf"
keys = [
  "/nginx/upstream",
]
check_cmd = "/usr/sbin/nginx -t -c {{.src}}"
reload_cmd = "/usr/sbin/service nginx restart"
mode = "0644"
```

### 3. Templates (`/etc/confd/templates/*.tmpl`)

Go text/template files that define the structure of configuration files:

```go
upstream app_servers {
{{range getvs "/nginx/upstream/*"}}
    server {{.}};
{{end}}
}

server {
    listen 80;
    server_name {{getv "/nginx/server_name"}};
    
    location / {
        proxy_pass http://app_servers;
    }
}
```

## Template Functions

confd extends Go's template system with powerful functions:

### Data Retrieval
- `get "/key"` - Get KVPair object (has .Key and .Value)
- `getv "/key"` - Get value only
- `gets "/key/*"` - Get all KVPairs matching pattern
- `getvs "/key/*"` - Get all values matching pattern
- `getenv "VAR"` - Get environment variable

### Conditionals
- `exists "/key"` - Check if key exists
- `ls "/key"` - List immediate children

### String Manipulation
- `base` - Get basename of path
- `dir` - Get directory of path
- `split` - Split string
- `replace` - Replace string
- `toLower`, `toUpper` - Case conversion
- `toJSON`, `toYAML` - Format conversion

### Utilities
- `lookupIP` - DNS IP lookup
- `lookupSRV` - DNS SRV record lookup
- `atoi` - String to integer
- `parseBool` - String to boolean
- `map` - Create key-value map

## Common Use Cases

### 1. Service Discovery

Automatically update load balancer configuration when services scale:

```go
# Template: haproxy.cfg.tmpl
{{range gets "/services/web/*"}}
server {{base .Key}} {{.Value}} check
{{end}}
```

### 2. Dynamic Application Configuration

Update application settings without redeployment:

```go
# Template: app.conf.tmpl
[database]
host = {{getv "/app/db/host"}}
port = {{getv "/app/db/port"}}
username = {{getv "/app/db/username"}}
password = {{getv "/app/db/password"}}
```

### 3. Container Initialization

Initialize containers with configuration from environment or secrets:

```bash
# In Dockerfile or entrypoint
confd -onetime -backend env
exec /app/start-server
```

### 4. Multi-Environment Configuration

Manage different configurations per environment:

```bash
# Development
confd -backend etcd -node http://dev-etcd:2379 -prefix /dev

# Production
confd -backend etcd -node http://prod-etcd:2379 -prefix /prod
```

### 5. Secret Management with Vault

Securely retrieve and inject secrets:

```bash
confd -backend vault \
  -node http://vault:8200 \
  -auth-type token \
  -auth-token $VAULT_TOKEN
```

## Quick Start Example

Here's a complete example to get started:

### Step 1: Install confd

```bash
# Download pre-built binary or build from source
make
# Binary will be in bin/confd
```

### Step 2: Store Configuration Data

```bash
# Using etcd
etcdctl set /myapp/database/host "db.example.com"
etcdctl set /myapp/database/port "5432"
etcdctl set /myapp/database/username "appuser"

# Or using environment variables
export MYAPP_DATABASE_HOST="db.example.com"
export MYAPP_DATABASE_PORT="5432"
export MYAPP_DATABASE_USERNAME="appuser"
```

### Step 3: Create Template Resource

```toml
# /etc/confd/conf.d/myapp.toml
[template]
src = "myapp.conf.tmpl"
dest = "/etc/myapp/app.conf"
keys = [
  "/myapp/database",
]
mode = "0644"
reload_cmd = "systemctl reload myapp"
```

### Step 4: Create Template

```go
# /etc/confd/templates/myapp.conf.tmpl
[database]
host = {{getv "/myapp/database/host"}}
port = {{getv "/myapp/database/port"}}
username = {{getv "/myapp/database/username"}}
```

### Step 5: Run confd

```bash
# One-time run
confd -onetime -backend etcd -node http://127.0.0.1:2379

# Watch mode for continuous updates
confd -watch -backend etcd -node http://127.0.0.1:2379

# Using environment variables
confd -onetime -backend env
```

## Project Status and Development

### Current Status

confd is actively maintained and undergoing modernization:

- **Go Modules**: Migrating to native Go modules support
- **etcd v3**: Consolidating etcd backends to use etcdv3 client libraries
- **Go Version**: Requires Go 1.19+
- **Security**: Removed legacy encryption functions in favor of secure alternatives

### Recent Changes

- etcd v2 deprecated; etcd and etcdv3 backends merged
- Removed `cget`, `cgets`, `cgetv`, `cgetvs` functions (unmaintained dependency)
- Updated to modern Go toolchain and dependencies
- Improved backend implementations and stability

## Common Patterns and Best Practices

### 1. Use Prefixes for Isolation

```bash
# Development environment
confd -prefix /dev/myapp

# Production environment
confd -prefix /prod/myapp
```

### 2. Validate Before Reload

```toml
check_cmd = "/usr/sbin/nginx -t -c {{.src}}"
reload_cmd = "/usr/sbin/service nginx restart"
```

This ensures invalid configurations don't break your service.

### 3. Use Noop Mode for Testing

```bash
confd -noop
# Shows what would change without actually changing files
```

### 4. Structured Keys

Organize keys hierarchically:
```
/myapp/
  /database/
    /host
    /port
    /username
  /cache/
    /redis/host
    /redis/port
```

### 5. Sync-Only Mode

Use `-sync-only` to update files without running check or reload commands:

```bash
confd -sync-only -onetime
```

## Integration Examples

### Docker Container

```dockerfile
FROM alpine:latest
RUN apk add --no-cache confd

COPY confd/ /etc/confd/

ENTRYPOINT ["/usr/bin/confd"]
CMD ["-onetime", "-backend", "env"]
```

### Kubernetes Init Container

```yaml
initContainers:
- name: confd
  image: confd:latest
  command: ["confd", "-onetime", "-backend", "env"]
  env:
  - name: MYAPP_DATABASE_HOST
    valueFrom:
      configMapKeyRef:
        name: myapp-config
        key: db.host
```

### systemd Service

```ini
[Unit]
Description=confd
After=network.target

[Service]
Type=simple
ExecStart=/usr/local/bin/confd -watch
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

## Comparison with Alternatives

### vs. Consul Template
- **confd**: Multi-backend support, simpler architecture
- **Consul Template**: Consul-specific, more Consul-native features

### vs. Ansible/Chef/Puppet
- **confd**: Lightweight, focused on runtime configuration
- **Configuration Management**: Full orchestration, deployment, provisioning

### vs. ConfigMaps (Kubernetes)
- **confd**: Backend-agnostic, works anywhere
- **ConfigMaps**: Kubernetes-native, integrated with K8s ecosystem

### vs. Custom Scripts
- **confd**: Standardized, tested, maintained
- **Custom Scripts**: Flexible but requires maintenance

## Getting Help

- **Documentation**: [docs/](docs/) directory
- **Quick Start**: [docs/quick-start-guide.md](docs/quick-start-guide.md)
- **Templates**: [docs/templates.md](docs/templates.md)
- **Configuration**: [docs/configuration-guide.md](docs/configuration-guide.md)
- **Community**: IRC #confd on Freenode
- **Mailing List**: [Google Groups](https://groups.google.com/forum/#!forum/confd-users)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on:
- Reporting issues
- Submitting pull requests
- Development setup
- Testing

## License

confd is released under the MIT License. See [LICENSE](LICENSE) for details.

---

## Summary

confd is a battle-tested, production-ready tool for managing configuration files dynamically. It bridges the gap between modern distributed configuration stores and traditional configuration files, making it easier to build responsive, configurable applications. Whether you're running in containers, VMs, or bare metal, confd provides a consistent, reliable way to manage configuration.

**Key Takeaway**: If you need to generate configuration files from data stored in etcd, Consul, Vault, or other backends, confd is the lightweight, reliable choice that's been proven in production environments worldwide.
