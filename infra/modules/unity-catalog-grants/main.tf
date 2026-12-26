# Unity Catalog grants for the healthcare catalog created by
# modules/unity-catalog. That module deliberately created the securables
# with an owner and no data grants; this module is the reviewed set of
# grants that decides who can actually read or write what.
#
# Synthetic data only in this project, but the matrix is shaped as if
# the catalog held PHI, so it follows minimum-necessary access:
#
#   pipeline service principal   the only writer. Reads landing files,
#                                writes bronze/silver/gold/quarantine.
#   data engineers (group)       read silver/gold/quarantine to debug
#                                conformance; no raw bronze payloads,
#                                no writes anywhere.
#   analysts (group)             read gold marts only. Bronze/silver
#                                hold row-level patient records and
#                                are never analyst-visible.
#   Power BI service principal   read gold marts only, matching the
#                                semantic model in docs/powerbi.md,
#                                which reads nothing below gold.
#
# Nobody gets ALL_PRIVILEGES or MANAGE, nothing is granted to
# `account users`, and no human principal gets direct file access
# (READ_FILES/WRITE_FILES on external locations): file access would
# bypass table grants and the row filters / PHI column masking that
# in sql/governance/. The one file grant is the pipeline reading
# the landing external location, which is registered read-only.
#
# databricks_grants is authoritative for each securable it manages:
# applying this module removes any grant on these securables that is
# not declared here. That is intentional — access changes go through
# code review, not the workspace UI — but it means this module must be
# the only place grants on the healthcare catalog are managed. The
# catalog/schema owner (modules/unity-catalog `owner`) keeps ownership
# rights regardless; ownership is administration, not a data grant.

locals {
  # Privilege sets, named once so the matrix below reads as a matrix
  # and a privilege cannot be typo'd into one schema but not another.
  pipeline_schema_privileges = ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE"]
  read_schema_privileges     = ["USE_SCHEMA", "SELECT"]
}

# --- Catalog -------------------------------------------------------------
# USE_CATALOG is traversal only: it lets a principal see the catalog
# exists and reach schemas it separately holds USE_SCHEMA on. It grants
# no data access by itself, which is why every principal gets it and
# the real boundary is drawn at schema level below.

resource "databricks_grants" "catalog" {
  catalog = var.catalog_name

  grant {
    principal  = var.pipeline_principal
    privileges = ["USE_CATALOG"]
  }

  grant {
    principal  = var.data_engineers_principal
    privileges = ["USE_CATALOG"]
  }

  grant {
    principal  = var.analysts_principal
    privileges = ["USE_CATALOG"]
  }

  grant {
    principal  = var.powerbi_principal
    privileges = ["USE_CATALOG"]
  }
}

# --- Bronze --------------------------------------------------------------
# Raw FHIR/HL7 payloads as landed, payload hash and all: the most
# PHI-dense layer and the replayable source of truth. Pipeline only.
# Engineers debug from silver/quarantine, where records are conformed
# and failures carry reasons; nobody needs routine raw-payload reads.

resource "databricks_grants" "bronze" {
  schema = "${var.catalog_name}.bronze"

  grant {
    principal  = var.pipeline_principal
    privileges = local.pipeline_schema_privileges
  }
}

# --- Silver --------------------------------------------------------------
# Conformed row-level entities (SCD2 patient dimension, conditions,
# observations, medications). Pipeline writes; engineers read to debug
# conformance. Analysts and BI never see row-level silver data.

resource "databricks_grants" "silver" {
  schema = "${var.catalog_name}.silver"

  grant {
    principal  = var.pipeline_principal
    privileges = local.pipeline_schema_privileges
  }

  grant {
    principal  = var.data_engineers_principal
    privileges = local.read_schema_privileges
  }
}

# --- Gold ----------------------------------------------------------------
# Analytics marts (patient 360, PMPM, readmissions): the only layer BI
# reads, per docs/powerbi.md. Pipeline writes; engineers, analysts and
# the Power BI service principal read. SELECT without MODIFY means a
# compromised analyst/BI identity cannot alter published marts.

resource "databricks_grants" "gold" {
  schema = "${var.catalog_name}.gold"

  grant {
    principal  = var.pipeline_principal
    privileges = local.pipeline_schema_privileges
  }

  grant {
    principal  = var.data_engineers_principal
    privileges = local.read_schema_privileges
  }

  grant {
    principal  = var.analysts_principal
    privileges = local.read_schema_privileges
  }

  grant {
    principal  = var.powerbi_principal
    privileges = local.read_schema_privileges
  }
}

# --- Quarantine ----------------------------------------------------------
# Validation failures kept with reasons for review and replay. The
# quarantine tables the DDL declares live in silver today; this schema
# is reserved for quarantine outputs that outgrow it, and is granted
# on the same terms as silver so moving a table here changes no one's
# access. Engineers read it because triaging quarantined records is
# their job; analysts do not, because quarantined rows are raw
# row-level records that failed validation.

resource "databricks_grants" "quarantine" {
  schema = "${var.catalog_name}.quarantine"

  grant {
    principal  = var.pipeline_principal
    privileges = local.pipeline_schema_privileges
  }

  grant {
    principal  = var.data_engineers_principal
    privileges = local.read_schema_privileges
  }
}

# --- External locations --------------------------------------------------
# Exactly one file grant in the whole module: the pipeline reads raw
# files from the landing external location (registered read-only in
# modules/unity-catalog, so even this grant cannot rewrite history).
# No READ_FILES/WRITE_FILES on bronze/silver/gold/quarantine/
# checkpoints for anyone: the medallion tables are managed tables
# reached through table grants, and direct file access would bypass
# those grants plus the row filters and PHI masking in sql/governance/. The
# storage credential itself gets no grants either — creating external
# locations/tables stays with the catalog owner.

resource "databricks_grants" "landing_external_location" {
  external_location = var.landing_external_location_name

  grant {
    principal  = var.pipeline_principal
    privileges = ["READ_FILES"]
  }
}
