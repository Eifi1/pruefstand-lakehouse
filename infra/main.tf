# Ablage des Lakes in Azure: ein Speicherkonto mit Ordnerhierarchie (Data Lake Storage Gen2)
# und zwei Containern, einer für die angelieferten TDMS-Dateien und einer für die Tabellen.
#
# STAND: Entwurf. Diese Datei wurde noch nicht mit "terraform validate" geprüft und nie
# angewendet. Das Projekt läuft bisher nur lokal unter data/.
#
#   terraform init      Anbieter laden
#   terraform plan      zeigen, was angelegt würde
#   terraform apply     anlegen (kostet Geld, erst nach Prüfung des Plans)
#   terraform destroy   alles wieder entfernen

terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}

variable "subscription_id" {
  description = "Azure-Abonnement, in dem die Ressourcen angelegt werden"
  type        = string
}

variable "region" {
  description = "Azure-Region"
  type        = string
  default     = "switzerlandnorth"
}

variable "speicherkonto" {
  description = "Name des Speicherkontos: 3 bis 24 Zeichen, nur Kleinbuchstaben und Ziffern, weltweit eindeutig"
  type        = string
}

resource "azurerm_resource_group" "lake" {
  name     = "rg-pruefstand-lakehouse"
  location = var.region
}

resource "azurerm_storage_account" "lake" {
  name                     = var.speicherkonto
  resource_group_name      = azurerm_resource_group.lake.name
  location                 = azurerm_resource_group.lake.location
  account_tier             = "Standard"
  account_replication_type = "LRS"

  # Ordnerhierarchie einschalten: Das macht aus dem Speicherkonto einen Data Lake (Gen2)
  is_hns_enabled = true

  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
}

# Angelieferte TDMS-Dateien, je Prüfstand ein Ordner
resource "azurerm_storage_data_lake_gen2_filesystem" "landing" {
  name               = "landing"
  storage_account_id = azurerm_storage_account.lake.id
}

# Iceberg-Tabellen (Bronze, Silber, Gold)
resource "azurerm_storage_data_lake_gen2_filesystem" "warehouse" {
  name               = "warehouse"
  storage_account_id = azurerm_storage_account.lake.id
}

output "warehouse_pfad" {
  description = "Pfad für spark.sql.catalog.lake.warehouse"
  value       = "abfss://${azurerm_storage_data_lake_gen2_filesystem.warehouse.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
}
