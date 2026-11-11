"""Simulation de bout en bout de 05_workspace_config : .db_internal / .ide exclus, repos paginés,
avertissements explicites quand le compte n'est pas admin du workspace (cas client datalab) ;
écriture des objets par lots bornés en octets, un échec d'écriture n'empêche plus l'export des jobs
et des pipelines (cas datalab : lot de 645 Mo au-delà de spark.rpc.message.maxSize)."""
import base64
import contextlib
import io
import json
import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, HERE)
from fakes import FakeSpark, install

ROOT = "abfss://c@s.dfs.core.windows.net/backup"
TREE = {"/": [("/Users", "DIRECTORY"), ("/Shared", "DIRECTORY"), ("/Repos", "DIRECTORY")],
        "/Users": [("/Users/favrel@gm.ch", "DIRECTORY")],
        "/Users/favrel@gm.ch": [("/Users/favrel@gm.ch/nb", "NOTEBOOK"), ("/Users/favrel@gm.ch/.db_internal", "DIRECTORY"),
                                ("/Users/favrel@gm.ch/.ide", "DIRECTORY")],
        "/Users/favrel@gm.ch/.db_internal": [("/Users/favrel@gm.ch/.db_internal/x", "FILE")],
        "/Shared": [("/Shared/f.sh", "FILE")]}


def run(admin: bool, tree=None, contents=None, max_task_bytes=None, write_max_bytes=None):
    listed, tree, contents = [], tree or TREE, contents or {}

    def api(path, params):
        if path == "/api/2.0/preview/scim/v2/Me":
            return 200, {"groups": [{"display": "users"}] + ([{"display": "admins"}] if admin else [])}
        if path == "/api/2.0/workspace/list":
            listed.append(params["path"])
            return 200, {"objects": [{"path": p, "object_type": t, "object_id": i}
                                     for i, (p, t) in enumerate(tree.get(params["path"], []))]}
        if path == "/api/2.0/workspace/export":
            c = contents.get(params["path"], b"print(1)")
            if isinstance(c, tuple):                                  # (statut, corps d'erreur)
                return c
            return 200, {"content": base64.b64encode(c).decode(), "file_type": "py"}
        if path.startswith("/api/2.0/permissions/"):
            if ".db_internal" in path:
                return 403, {"error_code": "PERMISSION_DENIED"}
            return 200, {"access_control_list": []}
        if path == "/api/2.0/repos":
            if not admin:
                return 200, {}                              # cas client : {} sans erreur
            if params.get("next_page_token") == "p2":
                return 200, {"repos": [{"id": 2, "path": "/Repos/b/r2"}]}
            return 200, {"repos": [{"id": 1, "path": "/Repos/a/r1"}], "next_page_token": "p2"}
        if path == "/api/2.1/jobs/list":
            return 200, {"jobs": [{"job_id": 7, "settings": {"name": "j"}}]} if admin else {}
        if path == "/api/2.1/jobs/get":
            return 200, {"job_id": 7, "settings": {"name": "j", "tasks": []}}
        if path == "/api/2.0/pipelines":
            return 200, {"statuses": [{"pipeline_id": "p1", "name": "etl"}]} if admin else {}
        if path == "/api/2.0/pipelines/p1":
            return 200, {"pipeline_id": "p1", "spec": {"name": "etl"}}
        return 404, {}

    files, widgets = {}, {"backup_root": ROOT, "backup_date": "2026-11-03",
                          "lib_path": os.path.join(HERE, "../../lib")}
    spark = FakeSpark(lambda q: [], files, max_task_bytes=max_task_bytes)
    g, out, req = install(spark, api, files, widgets)
    src = open(os.path.join(HERE, "../../notebooks/05_workspace_config.py"), encoding="utf-8").read()
    if write_max_bytes:                       # budget d'écriture réduit à l'échelle de la simulation
        assert "WRITE_MAX_BYTES = 64 * 1024 * 1024" in src
        src = src.replace("WRITE_MAX_BYTES = 64 * 1024 * 1024", f"WRITE_MAX_BYTES = {write_max_bytes}")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        try:
            exec(compile(src, "05_workspace_config", "exec"), g)
        except SystemExit as ex:
            summary = json.loads(str(ex))
        except RuntimeError as ex:            # 05 échoue en fin de notebook si des objets manquent
            summary = json.loads(str(ex).split("incomplet : ", 1)[1])
    return summary, buf.getvalue(), listed, files


summary, log, listed, files = run(admin=False)
assert not any(".db_internal" in p or ".ide" in p for p in listed), listed      # jamais parcourus
assert "pas admin du workspace" in log
assert "Aucun repo listé" in log and "Aucun pipeline listé" in log and "Aucun job trouvé" in log
assert summary["workspace_admin"] is False and summary["repos_count"] == 0
print("[SIM OK] 05 non admin : dossiers techniques exclus, avertissements explicites (repos, jobs, pipelines)")

summary, log, listed, files = run(admin=True)
assert "[OK] Compte du job admin du workspace" in log and "Aucun repo listé" not in log
assert summary["repos_count"] == 2, summary                       # deux pages de repos
assert summary["pipelines_ok"] == 1 and summary["jobs_ok"] == 1 and summary["notebooks_ok"] == 1
manifest = json.loads(files[f"{ROOT}/2026-11-03/workspace/manifest.json"])
assert manifest["exclude_names"] == [".db_internal", ".ide"]
assert {o["path"] for o in manifest["objects"]} == {"/Users/favrel@gm.ch/nb", "/Shared/f.sh"}
print("[SIM OK] 05 admin : repos paginés (2), job et pipeline exportés, manifest sans dossiers techniques")

# Cas datalab : contenus volumineux. Plafond d'une écriture (rpc) : 100 octets ; budget d'un lot : 100.
BIG_TREE = {"/": [("/Shared", "DIRECTORY")],
            "/Shared": [(f"/Shared/f{i}.csv", "FILE") for i in range(5)]
                       + [("/Shared/huge.bin", "FILE"), ("/Shared/d_societe", "NOTEBOOK")]}
contents = {f"/Shared/f{i}.csv": b"x" * 40 for i in range(5)}
contents["/Shared/huge.bin"] = b"y" * 150                       # seul, dépasse encore le plafond
contents["/Shared/d_societe"] = (400, {"error_code": "INVALID_PARAMETER_VALUE", "message": "cause précise"})
summary, log, listed, files = run(admin=True, tree=BIG_TREE, contents=contents,
                                  max_task_bytes=100, write_max_bytes=100)
writes = files[f"{ROOT}/2026-11-03/workspace/objects/writes"]
assert writes == [80, 80, 40], writes                           # lots ≤ 100 octets, dans l'ordre
assert summary["files_ok"] == 5 and summary["notebooks_error"] == 2, summary
assert "INVALID_PARAMETER_VALUE — cause précise" in log         # raison de l'API, pas le seul « HTTP 400 »
assert "/Shared/huge.bin" in log and "spark.rpc.message.maxSize" in log
assert summary["jobs_ok"] == 1 and summary["pipelines_ok"] == 1, summary   # 5.4 et 5.5 ont tourné
assert f"{ROOT}/2026-11-03/jobs/jobs_all.json" in files
manifest = json.loads(files[f"{ROOT}/2026-11-03/workspace/manifest.json"])
assert {o["path"] for o in manifest["objects"]} == {f"/Shared/f{i}.csv" for i in range(5)}
print("[SIM OK] 05 gros contenus : lots ≤ budget, objet trop gros compté en erreur, jobs et pipelines exportés")

# Option B (11.11) : un fichier de plus de 50 Mo, refusé par l'API d'export, est signalé sans faire
# échouer 05 — sinon le daily resterait « degraded » chaque nuit tant que le fichier existe
TL_TREE = {"/": [("/Shared", "DIRECTORY")],
           "/Shared": [("/Shared/nb", "NOTEBOOK"), ("/Shared/Base_primes.csv", "FILE")]}
too_large = (400, {"error_code": "BAD_REQUEST",
                   "message": "File size imported is (314572800 bytes), exceeded max size (52428800 bytes)"})
summary, log, listed, files = run(admin=True, tree=TL_TREE, contents={"/Shared/Base_primes.csv": too_large})
assert summary["notebooks_error"] == 0 and summary["files_too_large"] == 1, summary   # pas d'échec de 05
assert "Non exportable" in log and "/Shared/Base_primes.csv" in log
manifest = json.loads(files[f"{ROOT}/2026-11-03/workspace/manifest.json"])
assert [o["path"] for o in manifest["not_exportable"]] == ["/Shared/Base_primes.csv"], manifest
assert "52428800" in manifest["not_exportable"][0]["reason"]
print("[SIM OK] 05 fichier > 50 Mo : signalé non exportable dans le manifest, sans échec du notebook")
