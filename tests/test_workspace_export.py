# tests/test_workspace_export.py
import pytest
from lib.workspace_export import (
    explicit_acl, import_request, notebook_manifest_path, pipeline_create_payload, remap_path,
)


# ── Import d'un objet sauvegardé ─────────────────────────────────────────

def test_notebook_is_imported_with_its_extension_in_auto_format():
    # L'export AUTO renvoie file_type = 'py' / 'sql' / 'ipynb' ; l'import AUTO reconnaît le
    # notebook à l'extension + en-tête, et retire l'extension du nom final.
    req = import_request({"object_type": "NOTEBOOK", "file_type": "ipynb"}, "Y29udGVudA==", "/Users/u/analyse")
    assert req == {"path": "/Users/u/analyse.ipynb", "format": "AUTO", "content": "Y29udGVudA==", "overwrite": True}


def test_file_is_imported_raw_at_its_exact_path():
    # RAW : un fichier .py commençant par « # Databricks notebook source » reste un fichier
    req = import_request({"object_type": "FILE", "file_type": ""}, "eA==", "/Shared/scripts/run.sh")
    assert req["path"] == "/Shared/scripts/run.sh" and req["format"] == "RAW"


def test_dashboard_is_imported_auto_at_its_path():
    req = import_request({"object_type": "DASHBOARD", "file_type": ""}, "e30=", "/Shared/kpi.lvdash.json")
    assert req["path"] == "/Shared/kpi.lvdash.json" and req["format"] == "AUTO"


def test_remap_path_replaces_the_root_folder():
    assert remap_path("/Shared/etl/job", "") == "/Shared/etl/job"
    assert remap_path("/Shared/etl/job", "/Users/u/restore") == "/Users/u/restore/etl/job"
    assert remap_path("/Projets", "/Users/u/restore") == "/Users/u/restore/Projets"


# ── Manifest du différentiel : même format de chemin qu'avant ────────────

def test_manifest_path_keeps_previous_relative_format():
    assert notebook_manifest_path({"path": "/Shared/AdminScript/ControleTags", "language": "PYTHON"}) \
        == "Shared/AdminScript/ControleTags.py"
    assert notebook_manifest_path({"path": "/Users/u@x.ch/q", "language": "SQL"}) == "Users/u@x.ch/q.sql"
    assert notebook_manifest_path({"path": "/Shared/x", "language": None}) == "Shared/x.py"


# ── Permissions ──────────────────────────────────────────────────────────

def test_explicit_acl_keeps_direct_permissions_only():
    acl = [
        {"user_name": "owner@x.ch", "all_permissions": [{"permission_level": "IS_OWNER", "inherited": False}]},
        {"group_name": "admins", "all_permissions": [
            {"permission_level": "CAN_MANAGE", "inherited": True, "inherited_from_object": ["/jobs/"]}]},
        {"group_name": "data-team", "all_permissions": [{"permission_level": "CAN_MANAGE_RUN", "inherited": False}]},
        {"service_principal_name": "abc-123", "all_permissions": [
            {"permission_level": "CAN_VIEW", "inherited": False},
            {"permission_level": "CAN_MANAGE", "inherited": True}]},
    ]
    # IS_OWNER exclu : la ressource recréée appartient à l'identité qui restaure (transfert manuel)
    assert explicit_acl(acl) == [
        {"group_name": "data-team", "permission_level": "CAN_MANAGE_RUN"},
        {"service_principal_name": "abc-123", "permission_level": "CAN_VIEW"},
    ]


def test_explicit_acl_of_empty_or_missing():
    assert explicit_acl([]) == []
    assert explicit_acl(None) == []


# ── Pipelines ────────────────────────────────────────────────────────────

def test_pipeline_payload_drops_identifiers():
    spec = {"id": "abc", "name": "ingest", "catalog": "prod", "schema": "bronze",
            "libraries": [{"notebook": {"path": "/Shared/etl/ingest"}}], "continuous": False}
    payload = pipeline_create_payload(spec)
    assert "id" not in payload
    assert payload["name"] == "ingest" and payload["libraries"] == spec["libraries"]
    assert spec["id"] == "abc"   # l'original n'est pas modifié


# ── Liste complète des jobs (05_workspace_config) ────────────────────────

from types import SimpleNamespace

from lib.workspace_export import call_with_retry, list_all_jobs


class FakeJobsApi:
    """GET /api/2.1/jobs/list et /jobs/get ; enregistre les paramètres reçus."""

    def __init__(self, pages, details=None):
        self.pages, self.details, self.calls = pages, details or {}, []

    def __call__(self, path, params):
        self.calls.append((path, dict(params)))
        if path.endswith("/jobs/list"):
            return self.pages[params.get("page_token") or ""]
        pages = self.details[params["job_id"]]
        return pages[params.get("page_token") or ""]


def test_list_all_jobs_asks_expanded_tasks_as_lowercase_string():
    # requests transmet le booléen Python True sous la forme « True », que l'API ignore :
    # les jobs étaient sauvegardés sans leurs tâches.
    api = FakeJobsApi({"": {"jobs": []}})
    list_all_jobs(api)
    assert api.calls[0][1]["expand_tasks"] == "true"


def test_list_all_jobs_follows_pagination():
    api = FakeJobsApi({
        "": {"jobs": [{"job_id": 1, "settings": {"tasks": [{"task_key": "a"}]}}],
             "has_more": True, "next_page_token": "p2"},
        "p2": {"jobs": [{"job_id": 2, "settings": {"tasks": [{"task_key": "b"}]}}]},
    })
    assert [j["job_id"] for j in list_all_jobs(api)] == [1, 2]


def test_list_all_jobs_completes_truncated_tasks_with_jobs_get():
    # jobs/list renvoie au plus 100 tâches par job (has_more) : la définition complète vient de jobs/get
    api = FakeJobsApi(
        {"": {"jobs": [{"job_id": 7, "has_more": True, "settings": {"tasks": [{"task_key": "t1"}]}}]}},
        {7: {"": {"job_id": 7, "has_more": True, "next_page_token": "x",
                  "settings": {"name": "gros", "tasks": [{"task_key": "t1"}]}},
             "x": {"job_id": 7, "settings": {"tasks": [{"task_key": "t2"}]}}}},
    )
    job = list_all_jobs(api)[0]
    assert [t["task_key"] for t in job["settings"]["tasks"]] == ["t1", "t2"]
    assert job["settings"]["name"] == "gros" and "has_more" not in job


# ── Réessais sur limitation de débit (HTTP 429) ──────────────────────────

def _resp(code, retry_after=None):
    return SimpleNamespace(status_code=code, headers={"Retry-After": retry_after} if retry_after else {})


def test_retry_on_429_until_success_honouring_retry_after():
    responses, sleeps = [_resp(429, "3"), _resp(429), _resp(200)], []
    r = call_with_retry(lambda: responses.pop(0), sleep=sleeps.append)
    assert r.status_code == 200
    assert sleeps[0] == 3 and len(sleeps) == 2


def test_retry_gives_up_and_returns_last_response():
    sleeps = []
    r = call_with_retry(lambda: _resp(429), retries=3, sleep=sleeps.append)
    assert r.status_code == 429 and len(sleeps) == 3


def test_no_retry_on_client_error():
    calls = []
    r = call_with_retry(lambda: calls.append(1) or _resp(404), sleep=lambda s: None)
    assert r.status_code == 404 and len(calls) == 1


# ── Objet déjà présent à la restauration (jobs, pipelines) ───────────────

from lib.workspace_export import conflict_action, job_reset_payload, pipeline_edit_payload


def test_absent_object_is_created_whatever_the_mode():
    assert conflict_action("skip", exists=False) == "create"
    assert conflict_action("replace", exists=False) == "create"


def test_existing_object_is_skipped_or_replaced_in_place():
    assert conflict_action("skip", exists=True) == "skip"
    assert conflict_action("replace", exists=True) == "replace"


def test_recreate_is_the_old_name_of_replace():
    # « recreate » créait un second job à côté de l'existant (deux exécutions planifiées) et
    # supprimait le pipeline existant avec ses tables : il remplace désormais en place
    assert conflict_action("recreate", exists=True) == "replace"


def test_unknown_mode_is_refused():
    with pytest.raises(ValueError):
        conflict_action("overwrite", exists=True)


def test_job_reset_keeps_the_existing_job_id():
    assert job_reset_payload(42, {"name": "j", "tasks": []}) == {
        "job_id": 42, "new_settings": {"name": "j", "tasks": []}}


def test_pipeline_edit_targets_the_existing_pipeline():
    spec = {"id": "ancien", "pipeline_id": "ancien", "name": "p", "catalog": "c"}
    assert pipeline_edit_payload("actuel", spec) == {"id": "actuel", "name": "p", "catalog": "c"}


# ── Écriture des objets exportés par lots bornés en octets ───────────────

from lib.workspace_export import export_error, split_by_bytes


def test_rows_are_split_so_that_no_write_exceeds_the_byte_budget():
    # Cas datalab : 500 objets d'un lot pesaient 645 Mo, au-delà de spark.rpc.message.maxSize
    # (256 Mo) — l'écriture Spark du lot échouait et faisait tomber tout 05_workspace_config
    rows = [("a", 40), ("b", 40), ("c", 40), ("d", 10)]
    groups = split_by_bytes(rows, size=lambda r: r[1], max_bytes=100)
    assert groups == [[("a", 40), ("b", 40)], [("c", 40), ("d", 10)]]
    assert all(sum(r[1] for r in g) <= 100 for g in groups)


def test_an_object_larger_than_the_budget_is_written_alone():
    rows = [("small", 10), ("huge", 300), ("small2", 10)]
    assert split_by_bytes(rows, size=lambda r: r[1], max_bytes=100) == [
        [("small", 10)], [("huge", 300)], [("small2", 10)]]


def test_no_rows_gives_no_group():
    assert split_by_bytes([], size=len, max_bytes=100) == []


# ── Message d'échec d'export ─────────────────────────────────────────────

def test_export_error_keeps_the_api_reason():
    # Le seul « HTTP 400 » ne disait pas pourquoi l'objet n'était pas exporté
    body = '{"error_code":"MAX_NOTEBOOK_SIZE_EXCEEDED","message":"File size exceeds the limit"}'
    assert export_error("/Users/x/big.csv", 400, body) == \
        "/Users/x/big.csv: HTTP 400 MAX_NOTEBOOK_SIZE_EXCEEDED — File size exceeds the limit"


def test_export_error_with_a_non_json_body_is_truncated():
    msg = export_error("/p", 502, "<html>" + "x" * 1000)
    assert msg.startswith("/p: HTTP 502 — <html>") and len(msg) < 300


# ── Objet trop gros pour l'API d'export (> 50 Mo) ────────────────────────

from lib.workspace_export import is_too_large_export

TOO_LARGE = ('{"error_code":"BAD_REQUEST","message":"File size imported is (314572800 bytes), '
             'exceeded max size (52428800 bytes)"}')   # réponse réelle de l'API


def test_api_size_limit_refusal_is_recognized():
    assert is_too_large_export(400, TOO_LARGE)


@pytest.mark.parametrize("status, body", [
    (400, '{"error_code":"INVALID_PARAMETER_VALUE","message":"Path is a directory"}'),
    (404, TOO_LARGE),                       # seul un refus 400 est une limite de taille
    (400, "<html>Bad Request</html>"),
])
def test_other_failures_are_not_size_limits(status, body):
    assert not is_too_large_export(status, body)


# ── Retours datalab du 25.11 : autres refus de l'API d'export ────────────

from lib.workspace_export import is_gone_export, job_file_name, needs_source_export

NOTEBOOK_TOO_LARGE = ('{"error_code":"BAD_REQUEST","message":"The notebook at \\"/Users/u@x.ch/.conversations/c\\" has '
                      'exceeded the memory limit. Try clearing cell outputs or removing visualizations to reduce the '
                      'size.\n\n(Notebook size exceeded the byte limit: 10563074 > 10485760 bytes.)"}')
GONE = '{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"Path (/Users/x/src/README.md) doesn\'t exist."}'
BAD_JUPYTER = ('{"error_code":"INVALID_PARAMETER_VALUE","message":"The Jupyter file may not be a valid notebook '
               'or may be an unsupported version."}')


def test_notebook_over_10_mb_is_a_size_limit_too():
    assert is_too_large_export(400, NOTEBOOK_TOO_LARGE)


def test_object_deleted_during_the_backup_is_recognized():
    assert is_gone_export(404, GONE)
    assert not is_gone_export(404, "<html>Not Found</html>")      # 404 d'un proxy : vraie erreur
    assert not is_gone_export(400, GONE)


def test_invalid_jupyter_notebook_is_retried_as_source():
    assert needs_source_export(400, BAD_JUPYTER)
    assert not needs_source_export(400, TOO_LARGE) and not needs_source_export(404, BAD_JUPYTER)


def test_job_file_name_is_safe_and_bounded():
    assert job_file_name(7, "Mon job (prod) / v2") == "7_Mon_job__prod____v2.json"
    long_name = "Deploy_Notebooks_-_" + "_".join(f"edp_gm360_table{i}" for i in range(40))
    name = job_file_name(10466902716103, long_name)
    assert name.startswith("10466902716103_Deploy_Notebooks_-_edp_gm360_table0") and name.endswith(".json")
    assert len(name) <= 120                                        # cas client : « The request URI is invalid »
    assert job_file_name(8, None) == "8_8.json"
