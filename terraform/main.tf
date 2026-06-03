terraform {
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.40"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
  }
}

provider "azurerm" { features {} }
provider "databricks" {
  host  = azurerm_databricks_workspace.ws.workspace_url
}

variable "location"       { default = "eastus" }
variable "env"            { default = "prod" }

# ── Azure resources ────────────────────────────────────────────────
resource "azurerm_resource_group" "rg" {
  name     = "lakehouse-${var.env}-rg"
  location = var.location
}

resource "azurerm_databricks_workspace" "ws" {
  name                = "lakehouse-${var.env}-ws"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "premium"    # required for Unity Catalog
}

# ── Unity Catalog metastore (one per region) ───────────────────────
resource "databricks_metastore" "this" {
  name          = "lakehouse-metastore"
  region        = var.location
  owner         = "data-engineers"
  force_destroy = false
}

resource "databricks_metastore_assignment" "this" {
  metastore_id         = databricks_metastore.this.id
  workspace_id         = azurerm_databricks_workspace.ws.workspace_id
  default_catalog_name = "catalog"
}

# ── Unity Catalog: schemas ─────────────────────────────────────────
resource "databricks_schema" "bronze" {
  catalog_name = "catalog"
  name         = "bronze"
  depends_on   = [databricks_metastore_assignment.this]
}

resource "databricks_schema" "silver" {
  catalog_name = "catalog"
  name         = "silver"
  depends_on   = [databricks_metastore_assignment.this]
}

resource "databricks_schema" "gold" {
  catalog_name = "catalog"
  name         = "gold"
  depends_on   = [databricks_metastore_assignment.this]
}

# ── Job cluster ───────────────────────────────────────────────────
resource "databricks_cluster" "pipeline" {
  cluster_name            = "lakehouse-pipeline-${var.env}"
  spark_version           = "14.3.x-scala2.12"
  node_type_id            = "Standard_DS3_v2"
  autotermination_minutes = 30

  autoscale {
    min_workers = 2
    max_workers = 8
  }

  spark_conf = {
    "spark.databricks.delta.preview.enabled" = "true"
    "spark.databricks.unityCatalog.enabled"  = "true"
  }
}

# ── Databricks Workflow ────────────────────────────────────────────
resource "databricks_job" "pipeline" {
  name = "Medallion Pipeline — ${var.env}"

  task {
    task_key = "bronze"
    existing_cluster_id = databricks_cluster.pipeline.id
    notebook_task {
      notebook_path = "/Repos/data-engineering/lakehouse/notebooks/01_bronze_ingestion"
    }
  }

  task {
    task_key = "silver"
    depends_on { task_key = "bronze" }
    existing_cluster_id = databricks_cluster.pipeline.id
    notebook_task {
      notebook_path = "/Repos/data-engineering/lakehouse/notebooks/02_silver_transform"
    }
  }

  task {
    task_key = "gold"
    depends_on { task_key = "silver" }
    existing_cluster_id = databricks_cluster.pipeline.id
    notebook_task {
      notebook_path = "/Repos/data-engineering/lakehouse/notebooks/03_gold_mart"
    }
  }

  schedule {
    quartz_cron_expression = "0 0 3 * * ?"   # 03:00 UTC daily
    timezone_id            = "UTC"
  }
}

output "workspace_url" { value = azurerm_databricks_workspace.ws.workspace_url }
output "job_id"        { value = databricks_job.pipeline.id }
