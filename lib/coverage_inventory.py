# lib/coverage_inventory.py
"""
Inventaire de couverture : fichier JSON unique, écrit par 00_orchestrator dans `meta_root` à la fin
de chaque backup, qui résume ce que le backup contient réellement. diag_03_backup_coverage le lit à
la place des fichiers du backup : le compte qui produit le rapport voit le catalogue et `meta_root`,
jamais le stockage du backup (`backup_root`). Fonctions pures, sans Spark ni dbutils.
"""
import json
import re

INVENTORY_FILE = "coverage_inventory.json"
INVENTORY_VERSION = 1
BACKUP_VERSION = "v4.2"

UC_FILES = (("CATALOG", "01_catalogs.sql"), ("SCHEMA", "02_schemas.sql"), ("TABLE", "03_tables.sql"),
            ("VOLUME", "05_volumes.sql"), ("FUNCTION", "06_functions.sql"))

# Même règle que le bloc autonome de diag_03_backup_coverage (parité vérifiée par les tests)
_CREATED_OBJECT = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:EXTERNAL|MATERIALIZED|STREAMING|TEMPORARY)\s+)*"
    r"(?:CATALOG|SCHEMA|TABLE|VIEW|VOLUME|FUNCTION)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"((?:`[^`]+`|[\w$]+)(?:\.(?:`[^`]+`|[\w$]+)){0,2})",
    re.IGNORECASE | re.MULTILINE)


def exported_names(sql_text: str) -> set:
    """Noms complets (minuscules, sans backticks) des objets créés par un fichier uc_metadata/*.sql."""
    return {m.group(1).replace("`", "").lower() for m in _CREATED_OBJECT.finditer(sql_text or "")}


def inventory_path(meta_root: str) -> str:
    return f"{meta_root.rstrip('/')}/{INVENTORY_FILE}"


def collect_inventory(read_text, backup_root: str, backup_date: str, status: str,
                      manifest_written_at, written_at) -> dict:
    """Construit l'inventaire à partir des fichiers du backup du jour. `read_text(chemin)` renvoie le
    texte d'un fichier ou lève une exception.

    Le manifest du clone est obligatoire (sans lui, l'inventaire affirmerait qu'aucune table n'est
    sauvegardée). Tout autre fichier illisible est noté dans `unread` et vaut null : le rapport
    retombe alors, pour ce type d'objet seulement, sur le calcul des droits."""
    manifest = json.loads(read_text(f"{backup_root}/incremental/_manifests/{backup_date}.json"))
    base, unread = f"{backup_root}/{backup_date}", []

    def optional(label: str, parse):
        try:
            return parse(read_text(f"{base}/{label}"))
        except Exception:
            unread.append(label)
            return None

    exported = {kind: optional(f"uc_metadata/{name}", lambda t: sorted(exported_names(t)))
                for kind, name in UC_FILES}
    exported["JOB"] = optional("jobs/jobs_all.json",
                               lambda t: sorted(str(j.get("job_id")) for j in json.loads(t)))
    exported["PIPELINE"] = optional("pipelines/pipelines_all.json",
                                    lambda t: sorted(str(p.get("pipeline_id")) for p in json.loads(t)))
    ws = optional("workspace/manifest.json", json.loads)
    return {
        "inventory_version": INVENTORY_VERSION,
        "backup_version": BACKUP_VERSION,
        "date": backup_date,
        "status": status,
        "written_at": written_at.isoformat(timespec="seconds"),
        # Heure d'écriture du manifest du clone : une table créée après est « nouvelle », pas « absente »
        "manifest_written_at": manifest_written_at.isoformat(timespec="seconds"),
        "tables": {e["table"].lower(): e.get("status") for e in manifest},
        "exported": exported,
        "workspace": {
            "paths": None if ws is None else [o.get("path", "") for o in ws.get("objects", [])],
            "not_exportable": [] if ws is None else (ws.get("not_exportable") or []),
        },
        "unread": unread,
    }
