# lib/workspace_export.py
"""
Règles de restauration des objets du workspace (notebooks, fichiers, dashboards), des
permissions et des pipelines sauvegardés par 05_workspace_config.

Fonctions pures (dicts en entrée, dicts en sortie) : testables hors Databricks.
"""

# Extension utilisée historiquement dans le manifest du différentiel (par langage du notebook)
LANG_EXT = {"PYTHON": ".py", "SQL": ".sql", "SCALA": ".scala", "R": ".r"}

PRINCIPAL_KEYS = ("user_name", "group_name", "service_principal_name")


def import_request(obj: dict, content_b64: str, target_path: str) -> dict:
    """Corps de POST /api/2.0/workspace/import pour un objet exporté en format AUTO."""
    kind = obj.get("object_type")
    if kind == "NOTEBOOK":
        # L'import AUTO reconnaît un notebook à son extension (+ en-tête) et retire l'extension
        ext = f".{obj['file_type']}" if obj.get("file_type") else ".py"
        return {"path": target_path + ext, "format": "AUTO", "content": content_b64, "overwrite": True}
    if kind == "FILE":
        # RAW : le fichier reste un fichier, même s'il ressemble à un notebook
        return {"path": target_path, "format": "RAW", "content": content_b64, "overwrite": True}
    return {"path": target_path, "format": "AUTO", "content": content_b64, "overwrite": True}


def remap_path(path: str, target_root: str) -> str:
    """Remplace le dossier racine d'origine par target_root (vide = chemin d'origine)."""
    if not target_root:
        return path
    parts = path.strip("/").split("/", 1)
    rest = parts[1] if len(parts) > 1 else parts[0]
    return f"{target_root.rstrip('/')}/{rest}"


def notebook_manifest_path(entry: dict) -> str:
    """Chemin relatif d'un notebook dans le manifest du différentiel, au format historique
    (« Shared/dossier/notebook.py ») : un changement de format ferait apparaître tous les
    notebooks ajoutés ET supprimés au premier run."""
    return entry["path"].lstrip("/") + LANG_EXT.get(entry.get("language") or "PYTHON", ".py")


def explicit_acl(acl) -> list:
    """Permissions posées directement sur l'objet, au format de PUT /api/2.0/permissions.
    Exclut les droits hérités (recréés par le parent) et IS_OWNER (la ressource recréée
    appartient à l'identité qui restaure ; un transfert de propriété reste manuel)."""
    out = []
    for entry in acl or []:
        principal = next(((k, entry[k]) for k in PRINCIPAL_KEYS if entry.get(k)), None)
        if not principal:
            continue
        for perm in entry.get("all_permissions", []):
            if perm.get("inherited") or perm.get("permission_level") == "IS_OWNER":
                continue
            out.append({principal[0]: principal[1], "permission_level": perm["permission_level"]})
    return out


def list_all_jobs(get) -> list:
    """Définitions complètes de tous les jobs. get(path, params) → JSON de l'API REST.

    expand_tasks est passé en chaîne : requests transmet le booléen True sous la forme « True »,
    que l'API ignore — les jobs étaient alors sauvegardés sans leurs tâches. jobs/list tronque
    les tâches à 100 par job (has_more) : ces jobs sont relus en entier par jobs/get."""
    jobs, params = [], {"expand_tasks": "true", "limit": 100}
    while True:
        page = get("/api/2.1/jobs/list", params)
        jobs.extend(page.get("jobs", []))
        if not page.get("has_more"):
            break
        params = {**params, "page_token": page.get("next_page_token", "")}
    return [_full_job(get, j) if j.get("has_more") else j for j in jobs]


def _full_job(get, job: dict) -> dict:
    params = {"job_id": job["job_id"]}
    full = get("/api/2.1/jobs/get", params)
    page = full
    while page.get("has_more"):
        page = get("/api/2.1/jobs/get", {**params, "page_token": page.get("next_page_token", "")})
        for key, value in page.get("settings", {}).items():
            if isinstance(value, list):
                full["settings"].setdefault(key, []).extend(value)
    full.pop("has_more", None)
    full.pop("next_page_token", None)
    return full


RETRY_STATUS = (429, 500, 502, 503, 504)


def call_with_retry(do, retries: int = 6, base_delay: float = 2.0, sleep=None):
    """Exécute do() (→ réponse HTTP) et le rejoue sur limitation de débit (429) ou erreur serveur
    transitoire, en respectant Retry-After sinon avec un délai exponentiel. Renvoie la dernière
    réponse : à l'appelant de traiter un échec persistant."""
    if sleep is None:
        import time
        sleep = time.sleep
    response = do()
    for attempt in range(retries):
        if response.status_code not in RETRY_STATUS:
            return response
        retry_after = (response.headers or {}).get("Retry-After")
        sleep(float(retry_after) if retry_after and str(retry_after).isdigit()
              else min(base_delay * 2 ** attempt, 60))
        response = do()
    return response


def pipeline_create_payload(spec: dict) -> dict:
    """Corps de POST /api/2.0/pipelines à partir de la spec sauvegardée (sans identifiant)."""
    return {k: v for k, v in spec.items() if k not in ("id", "pipeline_id")}


# conflict_mode des restaurations de jobs et de pipelines. « recreate » est l'ancien nom de
# « replace » : il créait un second job à côté de l'existant (deux exécutions planifiées) et
# supprimait le pipeline existant, et avec lui les tables qu'il gère.
CONFLICT_MODES = {"skip": "skip", "replace": "replace", "recreate": "replace"}


def conflict_action(mode: str, exists: bool) -> str:
    """'create' si l'objet est absent ; sinon 'skip' (laissé tel quel) ou 'replace' (définition
    remplacée en place : même identifiant, même historique)."""
    if mode not in CONFLICT_MODES:
        raise ValueError(f"conflict_mode inconnu : {mode} (attendu : skip ou replace)")
    return "create" if not exists else CONFLICT_MODES[mode]


def job_reset_payload(job_id, settings: dict) -> dict:
    """Corps de POST /api/2.1/jobs/reset : remplace la définition, garde l'identifiant et l'historique."""
    return {"job_id": job_id, "new_settings": settings}


def pipeline_edit_payload(pipeline_id: str, spec: dict) -> dict:
    """Corps de PUT /api/2.0/pipelines/{id} : met à jour le pipeline existant sans le supprimer
    (supprimer un pipeline supprime les tables qu'il gère)."""
    return {**pipeline_create_payload(spec), "id": pipeline_id}


def split_by_bytes(rows: list, size, max_bytes: int) -> list:
    """Découpe rows en groupes d'au plus max_bytes (size(row) = octets de la ligne), dans l'ordre.
    Une écriture Spark de données locales embarque le lot entier dans une seule tâche, plafonnée par
    spark.rpc.message.maxSize (256 Mo) : 500 objets pouvaient dépasser 600 Mo. Une ligne plus grosse
    que le budget forme un groupe à elle seule (l'API d'export plafonne déjà chaque objet à 50 Mo)."""
    groups, current, current_bytes = [], [], 0
    for row in rows:
        n = size(row)
        if current and current_bytes + n > max_bytes:
            groups.append(current)
            current, current_bytes = [], 0
        current.append(row)
        current_bytes += n
    if current:
        groups.append(current)
    return groups


def export_error(path: str, status: int, body: str) -> str:
    """Message d'échec d'un export workspace : le code et le message de l'API, pas le seul statut HTTP
    (« HTTP 400 » ne disait pas, par exemple, que l'objet dépassait la taille exportable)."""
    import json
    try:
        d = json.loads(body)
        reason = " — ".join(x for x in (d.get("error_code"), d.get("message")) if x)
        return f"{path}: HTTP {status} {reason}".rstrip()
    except (ValueError, AttributeError):
        return f"{path}: HTTP {status} — {' '.join(str(body).split())[:200]}"


_TOO_LARGE_MARKERS = ("exceeded max size",          # fichier de plus de 50 Mo
                      "exceeded the byte limit",    # notebook de plus de 10 Mo (sorties de cellules comprises)
                      "exceeded the memory limit")


def is_too_large_export(status: int, body: str) -> bool:
    """Refus de l'API d'export pour un objet trop volumineux : fichier de plus de 50 Mo (HTTP 400
    « exceeded max size ») ou notebook de plus de 10 Mo (« exceeded the byte limit »).
    Limite de la plateforme, pas une panne du backup : l'objet est signalé « non exportable » sans
    faire échouer 05_workspace_config — sinon le daily resterait « degraded » tant qu'il existe."""
    return status == 400 and any(m in (body or "") for m in _TOO_LARGE_MARKERS)


def is_gone_export(status: int, body: str) -> bool:
    """Objet listé puis supprimé avant son export (HTTP 404 RESOURCE_DOES_NOT_EXIST) : il n'existe
    plus, il n'y a rien à sauvegarder. Un 404 sans ce code (proxy, URL) reste une erreur."""
    return status == 404 and "RESOURCE_DOES_NOT_EXIST" in (body or "")


def needs_source_export(status: int, body: str) -> bool:
    """Notebook que l'export AUTO ne sait pas rendre en Jupyter (HTTP 400 « The Jupyter file may not
    be a valid notebook ») : à réexporter au format SOURCE."""
    return status == 400 and "may not be a valid notebook" in (body or "")


def job_file_name(job_id, name, max_name: int = 80) -> str:
    """Nom du fichier individuel d'un job : identifiant + nom assaini et borné. Un nom de job très
    long donnait un chemin refusé par le stockage (« The request URI is invalid »)."""
    import re
    safe = re.sub(r"[^\w\-]", "_", str(name if name else job_id))[:max_name]
    return f"{job_id}_{safe}.json"
