# Databricks notebook source
# notebooks/01_uc_metadata.py

# COMMAND ----------
# MAGIC %md # 01 — Export Unity Catalog Metadata

# COMMAND ----------
import json
import sys
from datetime import date
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# dbutils.fs.put/head bypasse UC External Locations et exige une clé ABFS cluster.
# Ces helpers passent par Spark (UC credentials) pour écrire/lire sur ADLS.
def _uc_put(path: str, content: str, overwrite: bool = True) -> None:
    tmp = path + ".__tmp__"
    try: dbutils.fs.rm(tmp, recurse=True)
    except: pass
    spark.createDataFrame([(line,) for line in content.split("\n")], "value STRING") \
        .coalesce(1).write.mode("overwrite").text(tmp)
    parts = [f.path for f in dbutils.fs.ls(tmp)
             if not f.name.startswith("_") and not f.name.startswith(".")]
    if overwrite:
        try: dbutils.fs.rm(path)
        except: pass
    dbutils.fs.mv(parts[0], path)
    dbutils.fs.rm(tmp, recurse=True)

def _uc_head(path: str) -> str:
    # spark.read.text(path) peut lire 0 octet sur ce chemin même juste après une réécriture
    # complète dans la même session (observé en prod, confirmé via le panneau performance —
    # "Bytes read: 0 B") — dbutils.fs.head est plus fiable ici.
    return dbutils.fs.head(path, 10_000_000)

def _short(e) -> str:
    """Première ligne de l'erreur : les exceptions Spark embarquent une stacktrace JVM de
    centaines de lignes qui fait dépasser la limite de sortie du notebook (sortie tronquée)."""
    return " ".join(str(e).split("JVM stacktrace:")[0].split())[:300]

# COMMAND ----------
# DBTITLE 1, Paramètres
dbutils.widgets.text("backup_root", "", "Backup root (abfss://...)")
dbutils.widgets.text("backup_date", str(date.today()), "Date backup YYYY-MM-DD")
# lib/ est déployé par le bundle à côté de notebooks/ : …/files/notebooks/x → …/files/lib
_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_nb_path = _nb_path if _nb_path.startswith("/Workspace") else "/Workspace" + _nb_path
dbutils.widgets.text("lib_path", _nb_path.rsplit("/notebooks/", 1)[0] + "/lib", "Chemin vers lib/")

backup_root = dbutils.widgets.get("backup_root")
backup_date = dbutils.widgets.get("backup_date")
lib_path = dbutils.widgets.get("lib_path")

sys.path.insert(0, lib_path)
# Étape critique du backup : un lib/ pas encore redéployé ne doit pas la faire échouer,
# seul l'export volumes/fonctions est alors sauté (signalé dans le résultat).
try:
    from uc_ddl import (build_catalog_ddl, build_function_ddl, build_metric_view_ddl, build_volume_ddl,
                        is_technical_volume, qualify_create_name)
    uc_objects_error = None
except ImportError as e:
    uc_objects_error = f"lib/uc_ddl.py introuvable dans {lib_path} : {e}"
    print(f"[WARN] {uc_objects_error} — volumes et fonctions NON sauvegardés")
    # Formes historiques, sans emplacement ni catalogue dans le nom des vues
    build_catalog_ddl = lambda name, storage_root, comment: f"CREATE CATALOG IF NOT EXISTS `{name}`;"
    qualify_create_name = lambda ddl, catalog, schema, name: ddl
    build_metric_view_ddl = None

assert backup_root.startswith("abfss://"), "backup_root doit commencer par abfss://"

output_path = f"{backup_root}/{backup_date}/uc_metadata"

# COMMAND ----------
# DBTITLE 1, Export catalogs

# information_schema = schéma système UC (vues uniquement, non cloneable)
EXCLUDED_SCHEMAS = {"information_schema"}

# Catalogs sans données propres à sauvegarder : fédérés (Lakehouse Federation, données dans la
# base source), Delta Sharing (données chez le fournisseur), système et internes Databricks.
# Leur définition (connexion, partage) relève de l'IaC : un CREATE CATALOG simple les recréerait
# en catalog standard vide. Le type n'est pas dans information_schema, on le lit via l'API UC.
NON_BACKUP_CATALOG_TYPES = {"FOREIGN_CATALOG", "DELTASHARING_CATALOG", "SYSTEM_CATALOG", "INTERNAL_CATALOG"}

def _split_backup_catalogs(names: list, types: dict) -> tuple:
    """(catalogs à sauvegarder, {catalog exclu: type}) ; un type inconnu ou absent est gardé."""
    skipped = {n: types[n] for n in names if types.get(n) in NON_BACKUP_CATALOG_TYPES}
    return [n for n in names if n not in skipped], skipped

def _catalog_infos() -> dict:
    """{nom: définition du catalogue} via l'API Unity Catalog ; {} si elle est indisponible.
    Donne le type (absent d'information_schema) et l'emplacement géré (storage_root)."""
    import requests
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    url = f"{ctx.apiUrl().get()}/api/2.1/unity-catalog/catalogs"
    headers = {"Authorization": f"Bearer {ctx.apiToken().get()}"}
    infos, params = {}, {"max_results": 1000}
    try:
        while True:
            r = requests.get(url, headers=headers, params=params, timeout=30)
            r.raise_for_status()
            d = r.json()
            infos.update({c["name"]: c for c in d.get("catalogs", [])})
            if not d.get("next_page_token"):
                return infos
            params["page_token"] = d["next_page_token"]
    except Exception as e:
        print(f"[WARN] Types de catalog indisponibles (API Unity Catalog), catalogs fédérés / "
              f"Delta Sharing non filtrés : {str(e)[:200]}")
        return infos

_visible = [r.catalog for r in spark.sql("SHOW CATALOGS").collect() if r.catalog not in ("hive_metastore", "system", "samples")]
_infos = _catalog_infos()
catalogs, skipped_catalogs = _split_backup_catalogs(
    _visible, {n: i.get("catalog_type", "") for n, i in _infos.items()})
for _c, _t in sorted(skipped_catalogs.items()):
    print(f"[SKIP] Catalog {_c} ({_t}) non sauvegardé : définition à gérer en IaC")
# Avec MANAGED LOCATION : sans lui, la recréation échoue sur un metastore sans stockage racine
catalog_ddl = "\n".join(build_catalog_ddl(c, _infos.get(c, {}).get("storage_root"),
                                           _infos.get(c, {}).get("comment")) for c in catalogs)

_uc_put(f"{output_path}/01_catalogs.sql", catalog_ddl)
print(f"[01_catalogs] {len(catalogs)} catalogs exportés : {catalogs}")

# COMMAND ----------
# DBTITLE 1, Export schemas + tables (avec cache schemas)

# >>> REGLES TABLES
CLONEABLE_TYPES = ("MANAGED", "EXTERNAL")

# Types dont SHOW CREATE TABLE ne sait pas produire la définition : tables étrangères (Lakehouse
# Federation) et index AI / Vector Search (cas client : DATA_SOURCE_NOT_FOUND « unsupported »).
# Leur définition dépend d'une connexion ou d'un endpoint : à recréer en IaC, pas par le backup.
DDL_SKIPPED_TYPES = {"FOREIGN": "table étrangère ou index AI Search : définition à recréer en IaC"}


def cloneable_names(types: dict) -> set:
    """Tables dont les données se clonent : ni vues, ni vues matérialisées, ni tables étrangères."""
    return {name for name, kind in types.items() if kind in CLONEABLE_TYPES}


def ddl_skip_reason(kind):
    """Raison de ne pas exporter la définition, ou None si elle s'exporte (type inconnu compris)."""
    return DDL_SKIPPED_TYPES.get((kind or "").upper())


def api_table_types(get, catalog: str, schema: str) -> dict:
    """{table: table_type} via l'API Unity Catalog. get(path, params) → JSON.
    Repli quand information_schema est illisible : sans lui, toutes les entrées (vues comprises)
    partaient au clone, gonflaient les « ignorées » et masquaient les vraies tables non copiées."""
    types, params = {}, {"catalog_name": catalog, "schema_name": schema, "max_results": 50,
                         "omit_columns": "true", "omit_properties": "true"}
    while True:
        page = get("/api/2.1/unity-catalog/tables", params)
        types.update({t["name"]: t.get("table_type", "") for t in page.get("tables", [])})
        if not page.get("next_page_token"):
            return types
        params = {**params, "page_token": page["next_page_token"]}
# <<< REGLES TABLES


def _uc_api_get(path, params):
    import requests
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    r = requests.get(f"{ctx.apiUrl().get()}{path}", params=params, timeout=60,
                     headers={"Authorization": f"Bearer {ctx.apiToken().get()}"})
    r.raise_for_status()
    return r.json()


schema_ddls = []
table_ddls = []
table_names = []
view_count = 0          # définitions exportées hors clone (vues, metric views, vues matérialisées…)
ddl_skipped = {}        # {table: raison} : définition non exportable (tables étrangères, index)
untyped_schemas = []   # schémas dont le type des tables est resté inconnu (tout part au clone)

for catalog in catalogs:
    schemas = [
        r.databaseName for r in spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()
        if r.databaseName not in EXCLUDED_SCHEMAS
    ]
    for schema in schemas:
        schema_ddls.append(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`;")

        # Type de chaque table : seules MANAGED / EXTERNAL partent au clone (pas les vues), et les
        # tables étrangères / index ne sont pas exportés (SHOW CREATE TABLE les refuse)
        try:
            table_types = {
                r.table_name: r.table_type for r in spark.sql(f"""
                    SELECT table_name, table_type FROM `{catalog}`.information_schema.tables
                    WHERE table_schema = '{schema}'
                """).collect()
            }
        except Exception as e:
            try:
                table_types = api_table_types(_uc_api_get, catalog, schema)
                print(f"[WARN] information_schema illisible pour {catalog}.{schema} ({_short(e)}) "
                      f"— types des tables lus via l'API Unity Catalog")
            except Exception as e_api:
                # Dernier recours : tout part au clone, les vues y seront classées non clonables
                table_types = None
                untyped_schemas.append(f"{catalog}.{schema}")
                print(f"[WARN] Types des tables inconnus pour {catalog}.{schema} "
                      f"(information_schema : {_short(e)} ; API : {_short(e_api)}) — vues comprises dans le clone")
        cloneable_tables = None if table_types is None else cloneable_names(table_types)

        tables = spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").collect()
        for t in tables:
            fqn = f"`{catalog}`.`{schema}`.`{t.tableName}`"
            skip_reason = ddl_skip_reason((table_types or {}).get(t.tableName))
            if skip_reason:
                ddl_skipped[f"{catalog}.{schema}.{t.tableName}"] = skip_reason
                print(f"[SKIP] {catalog}.{schema}.{t.tableName} : {skip_reason}")
                continue
            try:
                try:
                    ddl_row = spark.sql(f"SHOW CREATE TABLE {fqn}").collect()[0][0]
                except Exception as e_show:
                    # SHOW CREATE TABLE refuse les metric views sur certains runtimes : définition
                    # reconstruite depuis le YAML (view_text) de DESCRIBE TABLE EXTENDED … AS JSON
                    if "ON_METRIC_VIEW" not in str(e_show) or build_metric_view_ddl is None:
                        raise
                    info = json.loads(spark.sql(f"DESCRIBE TABLE EXTENDED {fqn} AS JSON").collect()[0][0])
                    ddl_row = build_metric_view_ddl(catalog, schema, t.tableName, info["view_text"],
                                                    info.get("comment"))
                    print(f"[OK] Metric view {catalog}.{schema}.{t.tableName} : DDL reconstruite depuis sa définition YAML")
                table_ddls.append(qualify_create_name(ddl_row, catalog, schema, t.tableName) + ";")
                # Ajouter à la liste de clone uniquement si c'est une table réelle
                if cloneable_tables is None or t.tableName in cloneable_tables:
                    table_names.append(f"{catalog}.{schema}.{t.tableName}")
                else:
                    view_count += 1
                    print(f"[SKIP] Vue ignorée pour le clone (définition exportée) : {catalog}.{schema}.{t.tableName}")
            except Exception as e:
                print(f"[WARN] Impossible d'exporter {fqn}: {_short(e)}")

_uc_put(f"{output_path}/02_schemas.sql", "\n".join(schema_ddls))
print(f"[02_schemas] {len(schema_ddls)} schemas exportés")

_uc_put(f"{output_path}/03_tables.sql", "\n\n".join(table_ddls))
print(f"[03_tables] {len(table_ddls)} définitions exportées : {len(table_names)} "
      f"table{'s' if len(table_names) > 1 else ''} (données clonées ensuite par 02) et {view_count} "
      f"vue{'s' if view_count > 1 else ''} (définition seule)"
      + (f" ; {len(untyped_schemas)} schéma(s) au type inconnu, vues comptées comme tables" if untyped_schemas else "")
      + (f" ; {len(ddl_skipped)} table(s) étrangère(s) / index non exportés" if ddl_skipped else ""))

# COMMAND ----------
# DBTITLE 1, Export volumes + fonctions

# Pas de SHOW CREATE pour ces objets : les DDL sont reconstruits depuis information_schema
# (une requête par catalog et par vue, pas par schéma).
# Seules les métadonnées sont sauvegardées : le contenu des volumes MANAGED (fichiers)
# n'est pas copié ; celui des volumes EXTERNAL reste sur leur stockage d'origine.

def _rows(sql: str) -> list:
    return [r.asDict() for r in spark.sql(sql).collect()]

volume_ddls, volume_fqns, technical_volumes = [], [], []
function_ddls, function_fqns = [], []

for catalog in (catalogs if uc_objects_error is None else []):
    excluded = ", ".join(f"'{s}'" for s in EXCLUDED_SCHEMAS)
    try:
        for v in _rows(f"""
            SELECT * FROM `{catalog}`.information_schema.volumes
            WHERE volume_schema NOT IN ({excluded})
            ORDER BY volume_schema, volume_name
        """):
            # Volume technique <uuid>_checkpoints : état de streaming sans valeur de restauration,
            # souvent illisible par le compte de backup (PERMISSION_DENIED sur ses droits)
            if is_technical_volume(v["volume_name"]):
                technical_volumes.append(f"{catalog}.{v['volume_schema']}.{v['volume_name']}")
                continue
            volume_ddls.append(build_volume_ddl(v) + ";")
            volume_fqns.append(f"`{catalog}`.`{v['volume_schema']}`.`{v['volume_name']}`")
    except Exception as e:
        print(f"[WARN] Volumes {catalog}: {_short(e)}")

    try:
        routines = _rows(f"""
            SELECT * FROM `{catalog}`.information_schema.routines
            WHERE routine_schema NOT IN ({excluded})
            ORDER BY routine_schema, routine_name
        """)
        params, columns = {}, {}
        if routines:
            for p in _rows(f"SELECT * FROM `{catalog}`.information_schema.parameters"):
                params.setdefault((p["specific_schema"], p["specific_name"]), []).append(p)
            for c in _rows(f"SELECT * FROM `{catalog}`.information_schema.routine_columns"):
                columns.setdefault((c["specific_schema"], c["specific_name"]), []).append(c)
        for r in routines:
            key = (r["specific_schema"], r["specific_name"])
            fqn = f"`{catalog}`.`{r['routine_schema']}`.`{r['routine_name']}`"
            ddl = build_function_ddl(r, params.get(key, []), columns.get(key))
            if ddl is None:
                print(f"[WARN] Corps illisible (droits ?), fonction non exportée : {fqn}")
                continue
            function_ddls.append(ddl + ";")
            function_fqns.append(fqn)
    except Exception as e:
        print(f"[WARN] Fonctions {catalog}: {_short(e)}")

# Fichiers absents (plutôt que vides) si l'export a été sauté : un fichier vide
# laisserait croire au restore qu'il n'y avait aucun volume ni fonction.
if uc_objects_error is None:
    _uc_put(f"{output_path}/05_volumes.sql", "\n\n".join(volume_ddls))
    print(f"[05_volumes] {len(volume_ddls)} volumes exportés"
          + (f" ; {len(technical_volumes)} volume(s) technique(s) <uuid>_checkpoints exclu(s)" if technical_volumes else ""))

    _uc_put(f"{output_path}/06_functions.sql", "\n\n".join(function_ddls))
    print(f"[06_functions] {len(function_ddls)} fonctions exportées")

# COMMAND ----------
# DBTITLE 1, Export grants (catalogs, schemas, tables, volumes, fonctions)

grant_statements = []

# >>> GRANTS DIRECTS
def _is_direct_grant(g, fqn: str) -> bool:
    """SHOW GRANTS ON <objet> renvoie aussi les droits hérités du catalog / schéma (ObjectKey du
    parent). Réécrits « ON <objet> », ils deviendraient des grants explicites à la restauration :
    un droit retiré plus tard au niveau du catalog subsisterait sur chaque objet. Seuls les
    grants posés sur l'objet lui-même sont exportés."""
    key = getattr(g, "ObjectKey", None)
    if key is None:
        return True
    return key.replace("`", "").lower() == fqn.replace("`", "").lower()
# <<< GRANTS DIRECTS

for catalog in catalogs:
    # Grants catalog
    try:
        for g in spark.sql(f"SHOW GRANTS ON CATALOG `{catalog}`").collect():
            if _is_direct_grant(g, f"`{catalog}`"):
                grant_statements.append(f"GRANT {g.ActionType} ON CATALOG `{catalog}` TO `{g.Principal}`;")
    except Exception as e:
        print(f"[WARN] Grants catalog {catalog}: {_short(e)}")

    schemas = [ddl.split("`")[3] for ddl in schema_ddls if ddl.startswith(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`")]
    for schema in schemas:
        # Grants schema
        try:
            for g in spark.sql(f"SHOW GRANTS ON SCHEMA `{catalog}`.`{schema}`").collect():
                if _is_direct_grant(g, f"`{catalog}`.`{schema}`"):
                    grant_statements.append(f"GRANT {g.ActionType} ON SCHEMA `{catalog}`.`{schema}` TO `{g.Principal}`;")
        except Exception as e:
            print(f"[WARN] Grants schema {catalog}.{schema}: {_short(e)}")

        # Grants tables
        tables = spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").collect()
        for t in tables:
            fqn_plain = f"{catalog}.{schema}.{t.tableName}"
            fqn = f"`{catalog}`.`{schema}`.`{t.tableName}`"
            try:
                for g in spark.sql(f"SHOW GRANTS ON TABLE {fqn}").collect():
                    if _is_direct_grant(g, fqn):
                        grant_statements.append(f"GRANT {g.ActionType} ON TABLE {fqn} TO `{g.Principal}`;")
            except Exception as e:
                print(f"[WARN] Grants table {fqn_plain}: {_short(e)}")

# Grants volumes + fonctions
for securable, fqns in (("VOLUME", volume_fqns), ("FUNCTION", function_fqns)):
    for fqn in fqns:
        try:
            for g in spark.sql(f"SHOW GRANTS ON {securable} {fqn}").collect():
                if _is_direct_grant(g, fqn):
                    grant_statements.append(f"GRANT {g.ActionType} ON {securable} {fqn} TO `{g.Principal}`;")
        except Exception as e:
            print(f"[WARN] Grants {securable.lower()} {fqn}: {_short(e)}")

_uc_put(f"{output_path}/04_grants.sql", "\n".join(grant_statements))
print(f"[04_grants] {len(grant_statements)} grants exportés")

# COMMAND ----------
# DBTITLE 1, Retourner le manifest partiel

result = {
    "catalogs": catalogs,
    "skipped_catalogs": skipped_catalogs,
    "table_names": table_names,
    "view_count": view_count,
    "ddl_skipped": ddl_skipped,
    "untyped_schemas": untyped_schemas,
    "grant_count": len(grant_statements),
    "volume_count": len(volume_ddls),
    "technical_volumes_skipped": technical_volumes,
    "function_count": len(function_ddls),
    "uc_objects_error": uc_objects_error,
}
dbutils.notebook.exit(json.dumps(result))
