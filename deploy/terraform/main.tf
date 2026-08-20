# One zonal GKE cluster for the evidence runs. Every node pool is spot and
# everything carries the atlas label, which script/gcp_leftovers.sh uses to
# prove nothing was left behind after terraform destroy.

terraform {
  required_version = ">= 1.9"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project" { type = string }

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

variable "system_nodes" {
  type    = number
  default = 3
}

# Nodes for tenant workloads during the evidence runs. Zero except during a
# run. Small machines, because the number of pods a node may run, not its CPU,
# is what bounds concurrency for tiny workloads.
variable "work_nodes" {
  type    = number
  default = 0
}

variable "work_machine" {
  type    = string
  default = "n2-standard-2"
}

# The L4 pool scales from zero, so it costs nothing until a GPU job is
# admitted.
variable "gpu_max_nodes" {
  type    = number
  default = 1
}

provider "google" {
  project = var.project
  region  = var.region
  default_labels = {
    atlas = "true"
  }
}

locals {
  labels = { atlas = "true" }
}

resource "google_compute_network" "atlas" {
  name                    = "atlas"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "atlas" {
  name          = "atlas"
  network       = google_compute_network.atlas.id
  region        = var.region
  ip_cidr_range = "10.10.0.0/20"
  # Private work nodes pull from Artifact Registry through this rather than
  # through a NAT gateway.
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.64.0.0/14"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.68.0.0/20"
  }
}

resource "google_artifact_registry_repository" "atlas" {
  repository_id = "atlas"
  location      = var.region
  format        = "DOCKER"
  labels        = local.labels
}

# Nodes run as their own account with only what they need: write logs and
# metrics, and pull images. The project's default compute account is not
# assumed to exist.
resource "google_service_account" "nodes" {
  account_id   = "atlas-nodes"
  display_name = "Atlas GKE nodes"
}

resource "google_project_iam_member" "nodes" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/artifactregistry.reader",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_container_cluster" "atlas" {
  name                     = "atlas"
  location                 = var.zone
  network                  = google_compute_network.atlas.id
  subnetwork               = google_compute_subnetwork.atlas.id
  depends_on               = [google_project_iam_member.nodes]
  remove_default_node_pool = true
  initial_node_count       = 1
  node_config {
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }
  # GKE reports the first node pool's settings back as the cluster's
  # node_config, and any difference forces the whole cluster to be
  # replaced. The pools are managed below; this block only seeds the
  # default pool that is removed on creation.
  lifecycle {
    ignore_changes = [node_config]
  }
  deletion_protection = false
  resource_labels     = local.labels

  release_channel {
    channel = "REGULAR"
  }
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  workload_identity_config {
    workload_pool = "${var.project}.svc.id.goog"
  }
  # Metrics come from the in-cluster Prometheus; the managed collectors are
  # off so the run does not pay for two monitoring stacks.
  logging_config {
    enable_components = ["SYSTEM_COMPONENTS"]
  }
  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS"]
    managed_prometheus {
      enabled = false
    }
  }
}

resource "google_container_node_pool" "system" {
  name       = "system"
  cluster    = google_container_cluster.atlas.id
  location   = var.zone
  node_count = var.system_nodes
  node_config {
    machine_type    = "n2-standard-4"
    spot            = true
    disk_size_gb    = 50
    disk_type       = "pd-balanced"
    resource_labels = local.labels
    labels          = { "atlas.dev/pool" = "system" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

resource "google_container_node_pool" "work" {
  name       = "work"
  cluster    = google_container_cluster.atlas.id
  location   = var.zone
  node_count = var.work_nodes
  # Private nodes: the project's quota allows few external addresses, and
  # workload nodes need none.
  network_config {
    enable_private_nodes = true
  }
  node_config {
    machine_type = var.work_machine
    spot         = true
    # Standard disks: SSD capacity has a small regional quota that sixteen
    # nodes would exhaust, and these nodes only run sleeps.
    disk_size_gb    = 30
    disk_type       = "pd-standard"
    resource_labels = local.labels
    labels          = { "atlas.dev/pool" = "work" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    taint {
      key    = "atlas.dev/work"
      value  = "true"
      effect = "NO_SCHEDULE"
    }
  }
}

resource "google_container_node_pool" "gpu" {
  name     = "gpu"
  cluster  = google_container_cluster.atlas.id
  location = var.zone
  autoscaling {
    min_node_count = 0
    max_node_count = var.gpu_max_nodes
  }
  initial_node_count = 0
  node_config {
    machine_type    = "g2-standard-8"
    spot            = true
    disk_size_gb    = 100
    disk_type       = "pd-balanced"
    resource_labels = local.labels
    labels          = { "atlas.dev/pool" = "gpu" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    guest_accelerator {
      type  = "nvidia-l4"
      count = 1
      gpu_driver_installation_config {
        gpu_driver_version = "LATEST"
      }
    }
  }
}

output "registry" {
  value = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.atlas.repository_id}"
}

output "get_credentials" {
  value = "gcloud container clusters get-credentials atlas --zone ${var.zone} --project ${var.project}"
}

# Cloud Build runs as its own account too, staging source in a bucket that
# terraform destroy removes with everything in it.
resource "google_service_account" "build" {
  account_id   = "atlas-build"
  display_name = "Atlas image builds"
}

resource "google_project_iam_member" "build" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/artifactregistry.writer",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.build.email}"
}

resource "google_storage_bucket" "build" {
  name                        = "atlas-build-${var.project}"
  location                    = var.region
  force_destroy               = true
  uniform_bucket_level_access = true
  labels                      = local.labels
}

resource "google_storage_bucket_iam_member" "build" {
  bucket = google_storage_bucket.build.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.build.email}"
}

output "build_service_account" {
  value = google_service_account.build.id
}

output "build_bucket" {
  value = google_storage_bucket.build.name
}
