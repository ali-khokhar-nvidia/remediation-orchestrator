# Node Registry Documentation

## Overview

The **Node Registry** is a system for storing all identifiers used for a node across different systems (e.g., Slurm, Datacenter Serial, IP Address, Hostname, GCP Physical Host ID). It enables unified tracking and management of these identifiers for each datacenter node. It is a critical dependency in all of our datacenters for use cases such as:

- Converting between the Slurm identifier from a node entering breakfix to the serial identifier used by cloud provider scripts in example-dc and example-dc.
- Converting between datacenter node identifier and IP address, for executing commands, through a public cloud API.
- Other use cases.

The Node Registry consists of Remediation Orchestrator modules to:
- Retrieve node identifier information from a database,
- Gather node identifier information from external sources,
- Populate node registry information into the node database.

# Architecture

The Node Registry is designed with a modular architecture to support flexible integration with various data sources and systems. The main components are:

### Components

- **NodeRegistry Module (`noderegistry`)**  
  The core module responsible for storing and retrieving node information. It manages all database operations, versioning, and provides APIs for other modules to query node data. It also exposes a Starlark scripting interface and a web UI for browsing nodes.

- **Node inventory collectors**  
  Collectors return the authoritative node list for each sync run. Supported modes (configured via `syncnoderegistry.populator`):

  - **Script collector (`populator = "script"`)**: Runs a deployed Starlark populator script. Scripts must return complete node dicts including any `identifiers` they need (teleport, cloud provider, slurm, etc.). There is no automatic cross-module identifier enrichment.
  - **Kubernetes collector (`populator = "kubernetes"`)**: Lists nodes from configured kubeconfig contexts and maps UID, hostname, IP, tags, and a `kubernetes` identifier. When present, it also stores the unmodified Kubernetes `spec.providerID` as a `kubernetes_provider_id` identifier. This is an observed association, not a replacement relationship. The registry retains the last observed identifier if a later sync omits it, and identifiers need not be unique across nodes. Reverse lookup can match historical or stale records; before a provider operation, read the live Node and verify its UID and provider ID. No additional syncnoderegistry configuration is required; use the script collector for custom behavior.
  - **Nautobot collector (`populator = "nautobot"`)**: Reads the fleet from Nautobot, scoped by the deployment's untagged VLANs (`[modules.nautobot.registry]`). Uses the device serial number as `datacenter_node_id`, stores the Nautobot device UUID and asset tag as identifiers, and maps status, role, tenant, device type, and device family to tags. Location data (datahall, rack, position, site, region, provider) is deliberately not tagged; it belongs in structured node metadata. Devices with missing identity data (serial, name, parseable primary IP) or conflicting identity (a duplicate serial, name, or IP) are skipped and counted, so defective inventory data cannot block the rest of the fleet; only an empty result fails the run. A node's IP is populated only when Nautobot carries a `primary_ip4`; ephemeral claim-time addresses are deliberately never persisted to the registry, because they die with the claim and would go stale or point at another machine.

  For every collector, the store skips a node whose `datacenter_node_id` or non-empty hostname is not letters, digits, `.`, `_` and `-` starting with a letter or digit, and drops an identifier whose system node ID is not that set plus `:` and `/`, where it may also start with `/`. Each skip is counted in `maestro_noderegistry_invalid_value_total` and logged, and a skipped node keeps its rows and goes stale. A sync in which every node is skipped fails.

- **SyncNodeRegistry Module (`syncnoderegistry`)**  
  This module orchestrates the periodic synchronization of node data into noderegistry. It selects a collector based on `populator`, applies optional hardcoded nodes and hostname tag patterns, and writes results via `noderegistry.SetNodeIdentifiers`. A hardcoded node with a value the store would skip fails config validation.
### Data Flow

The typical data flow in the Node Registry system is as follows:

[Node Inventory Collectors] → [SyncNodeRegistry] → [NodeRegistry Database]
                                                 ↓
                                    [Noderegistry Module Queries Data]











# Core Data Structures 
This section contains the core data structures representing nodes stored in the registry and their identifiers.


### DatacenterNode
The primary entity representing a physical node in the datacenter with the following key attributes:


```go
// DatacenterNode represents a node in a datacenter with rich metadata and identifier mapping.
type DatacenterNode struct {
    DatacenterNodeID string                           // Unique identifier across the entire datacenter. Primary key identifying the node
    ClusterID        string                           // BCM cluster ID the node belongs to (e.g., "ne-hel-001").
    Hostname         string                           // The node's hostname.
    IP               netip.Addr                       // IP address of the node. Optional
    UpdatedAt        time.Time                        // Last time the node record was updated.
    Identifiers      map[string]*SystemNodeIdentifier // Map of system-specific identifiers (e.g., Slurm node ID, Teleport node ID).
    Version          int                              // Version number for tracking changes.
    Tags             []string                         // Array of tags for categorizing nodes.

    // Sync status information - track identifier freshness
    Sync SyncInfo // Synchronization status information, including freshness and sync source.
}
```

### SystemNodeIdentifier
The `SystemNodeIdentifier` struct represents how a datacenter node is identified within a specific external system (such as Slurm, Teleport, or other inventory/control systems). For each system, a node can have at most one unique identifier. In other words, there is a one-to-one mapping between a system and its identifier for a given node.

```go
// SystemNodeIdentifier represents a system-specific identifier for a node
type SystemNodeIdentifier struct {
	DatacenterNodeID string    `json:"datacenter_node_id" toml:"datacenter_node_id"`
	SystemName       string    `json:"system_name" toml:"system_name"`
	SystemNodeID     string    `json:"system_node_id" toml:"system_node_id"`
	UpdatedAt        time.Time `json:"updated_at" toml:"updated_at"`
	Version          int       `json:"version" toml:"version"`
}
```
### SyncInfo and SyncStatus

The Node Registry module tracks the freshness and provenance of DatacenterNode structs using the `SyncInfo` struct and the `SyncStatus` type.

`SyncStatus` is an enumeration that describes the freshness of a node's identifiers:

- **current**: Node identifiers are fresh and up-to-date, meaning they were included in the most recent syncnoderegistry run
- **stale**: Node identifiers haven't been updated recently, i.e they were not included in the most recent syncnoderegistry run
- **unknown**: Node has never been synced or the status is unclear.

```go
// SyncInfo represents sync status information for a node.
type SyncInfo struct {
    Status       SyncStatus // The sync status of the node (current, stale, unknown).
    LastSyncedAt *time.Time // The last time the node was synced.
    SyncedBy     string     // The sync source of the node.
}

// SyncStatus tracks the freshness of node data.
type SyncStatus string

const (
    SyncStatusCurrent SyncStatus = "current" // Node identifiers are fresh and up-to-date.
    SyncStatusStale   SyncStatus = "stale"   // Node identifiers haven't been updated recently.
    SyncStatusUnknown SyncStatus = "unknown" // Node has never been synced or status is unclear.
)
```

# Onboarding Guide

## Kubernetes-native clusters

For tenants running on Kubernetes, enable the Node Registry without a Starlark populator script:

```toml
[kubernetes]
kube_config_path = "/etc/maestro/kubeconfig"
sync_nodes_interval = "5m"

[modules.noderegistry]

[modules.syncnoderegistry]
sync_interval = "5m"
populator = "kubernetes"
```

The Kubernetes module uses each node's UID as `datacenter_node_id` and the node name as `hostname`. A `kubernetes` system identifier is stored with the node name for workflow lookups.

Only `sync_interval` and `populator` are required under `[modules.syncnoderegistry]`; there is no kubernetes-specific syncnoderegistry configuration. For Slurm-on-Kubernetes hybrids or custom identifier logic, use `populator = "script"` with a script that builds nodes from `kubernetes.list_nodes()`.

## Nautobot-backed clusters

For fleets inventoried in Nautobot, enable the Node Registry without a populator script:

```toml
[modules.nautobot]
url = "https://nautobot.example.com"
token = "..."
vlans = ["vlan-a", "vlan-b"]

[modules.nautobot.registry]

[modules.noderegistry]

[modules.syncnoderegistry]
sync_interval = "5m"
populator = "nautobot"
```

`vlans` are the deployment's untagged VLANs; the device on the far end of each cabled interface is in scope. Devices whose `device_type` model is not a compute model (override with `compute_models`, also on `[modules.nautobot]`) are excluded, so switches, power shelves, and DPU component rows never become registry nodes. The scope keys live on the parent table because the topology provider reads the same scope; the empty `[modules.nautobot.registry]` table is what enables the populator.

## Script populator clusters

This section provides a step-by-step guide for onboarding a new cluster into the NodeRegistry using a **script populator**. This approach is recommended for its flexibility and ability to integrate with a wide variety of inventory sources.

### Step 1: Configure NodeRegistry, ScriptNodeRegistryPopulator and SyncNodeRegistry

1. **Edit your Remediation Orchestrator configuration file** (e.g., `maestro.toml`) to enable the `noderegistry` and `scriptnoderegistrypopulator` modules, and configure `syncnoderegistry` to use the script collector:

    ```toml
    [modules.syncnoderegistry]
    sync_interval = "5m"
    populator = "script"

    [modules.noderegistry]

    [modules.scriptnoderegistrypopulator]
    ```


### Step 2: Implement a Script Populator

1. **Write a Remediation Orchestrator script** in starlark that:
    - Connects to your cluster's apis containing node information
    - Extracts node information.
    - Formats each node as a dictionary with required fields:
        - `datacenter_node_id`
        - `cluster_id`
        - `hostname`
        - `identifiers` (system-specific IDs)
        - `tags` (optional)

2. **Implement provider-specific inventory access** in the script, then return
   complete node dictionaries using the fields above.

---

### Step 3: Deploy the Populator Script

- Ensure the populator script has been deployed to Remediation Orchestrator

### Step 4: Run the Sync Process and Verify

- Wait for Remediation Orchestrator's `schedule_populate_node_registry` workflow to run in your cluster (you can also trigger the schedule to force a sync). This should run your populator script
- Verify the contents of noderegistry are as you expect by visiting the noderegistry page in Remediation Orchestrator under System > Node Registry (`/system/noderegistry`)

You have now onboarded your cluster onto noderegistry
