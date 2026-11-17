# tests/test_coverage_inventory.py
"""
Inventaire de couverture (lib/coverage_inventory.py) : fichier unique écrit par 00_orchestrator dans
meta_root, lu par diag_03_backup_coverage à la place des fichiers du backup. Le compte qui produit
le rapport n'a ainsi besoin d'aucun accès au stockage du backup (gouvernance du client).
"""
import json
from datetime import datetime
from pathlib import Path

import pytest

from lib.coverage_inventory import INVENTORY_FILE, collect_inventory, exported_names, inventory_path

SRC = (Path(__file__).resolve().parent.parent / "notebooks" / "diag_03_backup_coverage.py").read_text(encoding="utf-8")
R = {}
exec(SRC.split("# >>> REGLES")[1].split("# <<< REGLES")[0], R)

ROOT, D = "abfss://c@s.dfs.core.windows.net/data", "2026-11-17"
WRITTEN = datetime(2026, 11, 17, 3, 0)
TABLES_SQL = ("CREATE TABLE `lab`.`edp`.`T1` (id INT) USING delta;\n\n"
              "CREATE VIEW `lab`.`edp`.`v1` (id) AS SELECT 1;")


def backup_files():
    return {
        f"{ROOT}/incremental/_manifests/{D}.json": json.dumps([
            {"table": "lab.edp.T1", "status": "success"},
            {"table": "lab.edp.t2", "status": "error", "reason": "droits insuffisants"}]),
        f"{ROOT}/{D}/uc_metadata/01_catalogs.sql": "CREATE CATALOG IF NOT EXISTS `lab`;",
        f"{ROOT}/{D}/uc_metadata/02_schemas.sql": "CREATE SCHEMA IF NOT EXISTS `lab`.`edp`;",
        f"{ROOT}/{D}/uc_metadata/03_tables.sql": TABLES_SQL,
        f"{ROOT}/{D}/uc_metadata/05_volumes.sql": "CREATE VOLUME IF NOT EXISTS `lab`.`edp`.`vol`;",
        f"{ROOT}/{D}/uc_metadata/06_functions.sql": "",
        f"{ROOT}/{D}/jobs/jobs_all.json": json.dumps([{"job_id": 7, "settings": {"name": "j"}}]),
        f"{ROOT}/{D}/pipelines/pipelines_all.json": json.dumps([{"pipeline_id": "p1"}]),
        f"{ROOT}/{D}/workspace/manifest.json": json.dumps({
            "objects": [{"path": "/Users/a/nb1", "object_type": "NOTEBOOK"}],
            "not_exportable": [{"path": "/Users/a/big.csv", "reason": "HTTP 400"}]}),
    }


def collect(files, status="success"):
    def read_text(path):
        if path not in files:
            raise FileNotFoundError(path)
        return files[path]
    return collect_inventory(read_text, ROOT, D, status, manifest_written_at=WRITTEN,
                             written_at=datetime(2026, 11, 17, 4, 30))


def test_inventory_file_sits_at_the_meta_root():
    assert inventory_path("abfss://c@s.dfs.core.windows.net/meta/") == \
        f"abfss://c@s.dfs.core.windows.net/meta/{INVENTORY_FILE}"


def test_inventory_gathers_everything_the_coverage_report_reads():
    inv = collect(backup_files(), status="degraded")
    assert inv["inventory_version"] == 1 and inv["backup_version"] == "v4.2"
    assert (inv["date"], inv["status"]) == (D, "degraded")
    assert inv["manifest_written_at"] == "2026-11-17T03:00:00"
    assert inv["tables"] == {"lab.edp.t1": "success", "lab.edp.t2": "error"}
    assert inv["exported"] == {
        "CATALOG": ["lab"], "SCHEMA": ["lab.edp"], "TABLE": ["lab.edp.t1", "lab.edp.v1"],
        "VOLUME": ["lab.edp.vol"], "FUNCTION": [], "JOB": ["7"], "PIPELINE": ["p1"]}
    assert inv["workspace"] == {"paths": ["/Users/a/nb1"],
                                "not_exportable": [{"path": "/Users/a/big.csv", "reason": "HTTP 400"}]}
    assert inv["unread"] == []
    json.dumps(inv)                                   # sérialisable tel quel


def test_an_unreadable_backup_file_is_reported_not_fatal():
    files = backup_files()
    del files[f"{ROOT}/{D}/jobs/jobs_all.json"]       # 05 en échec : jobs non exportés
    del files[f"{ROOT}/{D}/workspace/manifest.json"]
    inv = collect(files)
    assert inv["exported"]["JOB"] is None and inv["workspace"]["paths"] is None
    assert inv["unread"] == ["jobs/jobs_all.json", "workspace/manifest.json"]
    assert inv["exported"]["PIPELINE"] == ["p1"]      # le reste est conservé


def test_a_missing_clone_manifest_is_fatal():
    """Sans le manifest du clone, l'inventaire dirait « aucune table sauvegardée » : mieux vaut échouer."""
    files = backup_files()
    del files[f"{ROOT}/incremental/_manifests/{D}.json"]
    with pytest.raises(FileNotFoundError):
        collect(files)


def test_exported_names_match_the_report_rule():
    """Même règle que le bloc autonome de diag_03 (dupliquée : le notebook n'importe pas lib/)."""
    sql = TABLES_SQL + "\nCREATE OR REPLACE FUNCTION `lab`.`edp`.`f`() RETURNS INT RETURN 1;\nCREATE CATALOG IF NOT EXISTS `x`;"
    assert exported_names(sql) == R["exported_names"](sql) == {"lab.edp.t1", "lab.edp.v1", "lab.edp.f", "x"}
    assert exported_names(None) == set()


# ── Lecture par le rapport de couverture (règle pure de diag_03) ─────────

def test_report_reads_back_what_the_orchestrator_wrote():
    p = R["parse_inventory"](json.loads(json.dumps(collect(backup_files(), status="degraded"))))
    assert (p["date"], p["status"], p["version"]) == (D, "degraded", "v4.2")
    assert p["backup_at"] == WRITTEN
    assert p["tables"] == {"lab.edp.t1": "success", "lab.edp.t2": "error"}
    assert p["exported"]["TABLE"] == {"lab.edp.t1", "lab.edp.v1"} and p["exported"]["JOB"] == {"7"}
    assert p["ws_paths"] == ["/Users/a/nb1"] and p["ws_not_exportable"][0]["path"] == "/Users/a/big.csv"
    assert p["unread"] == []


def test_report_keeps_unread_files_as_unknown():
    files = backup_files()
    del files[f"{ROOT}/{D}/jobs/jobs_all.json"]
    del files[f"{ROOT}/{D}/workspace/manifest.json"]
    p = R["parse_inventory"](collect(files))
    assert p["exported"]["JOB"] is None and p["ws_paths"] is None and p["ws_not_exportable"] == []
    assert p["unread"] == ["jobs/jobs_all.json", "workspace/manifest.json"]


@pytest.mark.parametrize("bad", [
    {}, {"inventory_version": 2, "date": D, "tables": {}}, {"inventory_version": 1, "tables": {}}, [], None])
def test_report_refuses_an_inventory_it_does_not_understand(bad):
    with pytest.raises(ValueError):
        R["parse_inventory"](bad)
