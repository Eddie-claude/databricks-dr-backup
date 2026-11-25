"""Génère DR_Backup_Guide_Deploiement_v4.2.docx.

Adapté de old/generate_guide.py (v3, 3 juin 2026) pour conserver la charte des guides
livrés au client. Reflète l'état du code après les correctifs de juillet et d'août :
weekly abandonné (Option C), retain_daily=30, VACUUM hebdomadaire et parallélisé,
cluster daily multi-worker, reprise d'un jour sur l'autre, archivage des logs,
notebooks de restauration 07 à 12, annexes dépannage. v4.2 : volumes et fonctions UC,
exclusion des catalogs fédérés / Delta Sharing, driver E8s_v3, audit des volumes,
rapport de couverture, ordre de restauration avec l'IaC.

La charte est dans docs/docx_style.py, partagée avec generate_release_notes.py.

Usage : python docs/generate_deployment_guide.py
"""

from docx.shared import Pt, RGBColor, Cm
from docx.enum.text import WD_ALIGN_PARAGRAPH
import datetime
import os

from docx_style import (
    BLUE,
    new_document,
    add_heading,
    add_code,
    add_table,
    add_note,
    add_warning,
    bullet,
    numbered,
)

doc = new_document()


# ── Page de titre ─────────────────────────────────────────────────────────────

doc.add_paragraph()
title = doc.add_paragraph()
title.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = title.add_run("DR Backup Databricks")
run.font.size = Pt(28)
run.font.bold = True
run.font.color.rgb = RGBColor(*BLUE)

subtitle = doc.add_paragraph()
subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = subtitle.add_run("Guide de déploiement et de configuration")
run.font.size = Pt(16)
run.font.color.rgb = RGBColor(0x40, 0x40, 0x40)

version = doc.add_paragraph()
version.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = version.add_run("Version 4.2")
run.font.size = Pt(13)
run.font.bold = True
run.font.color.rgb = RGBColor(0x40, 0x40, 0x40)

doc.add_paragraph()
meta = doc.add_paragraph()
meta.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = meta.add_run(f"KeyIT — {datetime.date.today().strftime('%d/%m/%Y')}")
run.font.size = Pt(11)
run.font.color.rgb = RGBColor(0x80, 0x80, 0x80)

doc.add_paragraph()
doc.add_paragraph()
changelog = doc.add_paragraph()
changelog.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = changelog.add_run("Nouveautés de la version 4.2")
run.font.size = Pt(11)
run.font.bold = True
doc.add_paragraph()

add_table(
    doc,
    ["Changement", "Section"],
    [
        ["Sauvegarde et restauration des volumes et fonctions Unity Catalog (définitions, permissions)", "§1.1, §9"],
        ["Catalogs fédérés et Delta Sharing exclus automatiquement du backup", "§1.2"],
        ["Mesure du contenu des volumes managés et des catalogs inaccessibles dans l'audit", "§3.1"],
        ["Rapport de couverture : ce qui est restaurable, et par quel moyen", "§3.4"],
        ["Correction de la saturation mémoire du driver ; driver Standard_E8s_v3", "§5.1"],
        ["Export de tout le workspace (notebooks, fichiers), des pipelines et des permissions des jobs", "§1.1, §9"],
        ["Sauvegarde des fichiers des volumes managés, restauration à une date donnée", "§1.1, §9"],
        ["Synchronisation automatique des droits du compte de backup (job dr-backup-grants-sync)", "§2.5"],
        ["Ordre de restauration avec l'infrastructure as code ; rejeu des seules permissions", "§9.2"],
        ["Messages d'erreur sans trace Java, qui tronquaient la sortie des notebooks", "—"],
        ["Dossier lib/ trouvé automatiquement : la variable lib_path disparaît", "§4.1, §4.2"],
        ["Jobs sauvegardés avec leurs tâches ; export du workspace sans perte (réessais)", "—"],
        ["Rapport : tables sauvegardées, non clonables et en erreur, avec leur liste", "A.6"],
        ["Restauration limitée aux tables du backup de référence ; filtres de l'orchestrateur", "§9"],
    ],
    col_widths=[13, 3],
)

doc.add_page_break()


# ── 1. Contexte ───────────────────────────────────────────────────────────────

add_heading(doc, "1. Contexte et objectifs", 1)

doc.add_paragraph(
    "Ce document décrit la procédure complète de déploiement de la solution DR Backup "
    "Databricks sur un workspace Azure Databricks gouverné par Unity Catalog. Il couvre "
    "l'environnement Azure à créer, le déploiement du code, le premier backup et sa "
    "validation."
)

doc.add_paragraph(
    "La solution sauvegarde les données et la configuration d'un workspace vers un compte "
    "de stockage ADLS Gen2, avec une rétention à deux niveaux et une restauration "
    "point-in-time. Elle est entièrement déployée par Databricks Asset Bundles (DAB) : "
    "aucune infrastructure externe, aucun agent, aucun accès sortant n'est requis."
)

add_heading(doc, "1.1 Ce que la solution sauvegarde", 2)

add_table(
    doc,
    ["Périmètre", "Contenu", "Notebook"],
    [
        ["Métadonnées Unity Catalog", "DDL des catalogs, schémas, tables, vues, volumes et fonctions (SQL, Python) ; permissions (GRANT)", "01_uc_metadata"],
        ["Données des tables Delta", "Copie complète par DEEP CLONE, puis incrémentale", "02_data_clone"],
        ["Fichiers des volumes managés", "Copie incrémentale, restauration à une date donnée", "14_volume_files"],
        ["Configuration du workspace", "Notebooks et fichiers de tout le workspace (/Repos exclu), définitions et permissions des jobs, pipelines, ACL, repos Git", "05_workspace_config"],
        ["Rapport et différentiel", "Comparaison avec la veille, rapport HTML", "03_diff, 04_report"],
    ],
    col_widths=[4.5, 8.5, 3.5],
)

add_heading(doc, "1.2 Ce que la solution ne sauvegarde pas", 2)

bullet(doc, "Les tables non Delta (Parquet externe, CSV, formats propriétaires) — ignorées avec un message explicite")
bullet(doc, "Les vues matérialisées et les Streaming Tables (non clonables)")
bullet(doc, "Les données des tables protégées par un filtre de lignes ou un masque de colonnes : "
            "DEEP CLONE les refuse quel que soit le compte. Leur définition est sauvegardée, leurs "
            "données sont à reconstruire (§3.5, §9.3)")
bullet(doc, "Les secrets et les scopes de secrets Databricks")
bullet(doc, "Les catalogs système : hive_metastore, system, samples")
bullet(doc, "Les catalogs fédérés (Lakehouse Federation) et Delta Sharing : leurs données restent dans la "
            "source ou chez le fournisseur, leur définition (connexion, partage) est à gérer en IaC")
bullet(doc, "Les données hors Unity Catalog (DBFS racine, montages legacy)")
bullet(doc, "Les fichiers des volumes externes : ils restent sur leur stockage d'origine, dont la protection relève de sa configuration Azure")
bullet(doc, "Les fichiers du workspace de plus de 50 Mo et les notebooks de plus de 10 Mo, sorties comprises (limites de l'API d'export) : signalés « non exportables » "
            "par 05_workspace_config et dans le rapport de couverture ; à placer dans un volume pour être sauvegardés")
bullet(doc, "Les volumes techniques nommés <uuid>_checkpoints (état de streaming d'un traitement) : sans valeur de "
            "restauration, le traitement reconstruit son état au redémarrage ; classés « Exclu » dans le rapport de couverture")

add_note(
    doc,
    "la solution sauvegarde vers un compte de stockage distinct du stockage de production. "
    "Elle protège contre la suppression accidentelle, la corruption logique et l'erreur "
    "humaine. Elle ne remplace pas une réplication géo-redondante contre la perte d'une "
    "région Azure : pour cela, activer GRS ou RA-GRS sur le compte de stockage de backup.",
)

add_heading(doc, "1.3 Architecture du stockage de backup", 2)

doc.add_paragraph("Après déploiement, l'arborescence du compte de stockage est la suivante :")

add_code(
    doc,
    "backup/\n"
    "  incremental/                      Tables Delta, mises a jour chaque jour\n"
    "    {catalog}/{schema}/{table}/      (seul le delta est ecrit)\n"
    "    _manifests/{AAAA-MM-JJ}.json     resultat de chaque table, chaque run\n"
    "    _checkpoints/{AAAA-MM-JJ}.json   reprise apres interruption\n"
    "    _last_versions.json              versions Delta deja sauvegardees\n"
    "    _reclone_archive/{AAAA-MM-JJ}/   anciennes copies remplacees (a purger a la main)\n"
    "  volumes/\n"
    "    files/{catalog}/{schema}/{volume}/{AAAA-MM-JJ}/   fichiers des volumes manages\n"
    "    _index/                          etat de chaque volume, jour par jour (Delta)\n"
    "  snapshots/\n"
    "    monthly/{AAAA-MM}/               archive mensuelle independante\n"
    "  {AAAA-MM-JJ}/                     DDL Unity Catalog, jobs, pipelines, workspace, rapport\n"
    "  latest.json                       pointeur vers le dernier backup",
)

doc.add_paragraph(
    "Le dossier incremental/ est la source de la restauration point-in-time : l'historique "
    "Delta y conserve 30 jours de versions. Le dossier snapshots/monthly/ contient une copie "
    "complète et autonome, indépendante de incremental/."
)

doc.add_page_break()


# ── 2. Prérequis ──────────────────────────────────────────────────────────────

add_heading(doc, "2. Prérequis", 1)

add_heading(doc, "2.1 Informations à préparer", 2)

add_table(
    doc,
    ["Information", "Exemple", "Où la trouver"],
    [
        ["URL du workspace Databricks", "https://adb-1234567890123456.7.azuredatabricks.net", "Portail Azure, ressource Databricks, champ URL"],
        ["Nom du compte de stockage de backup", "stclientdrbackup", "À créer, voir §2.2"],
        ["Nom du container", "uc-backup", "À créer, voir §2.2"],
        ["Nom de l'External Location UC", "drbackup-location", "À créer, voir §2.4"],
        ["Email de notification d'échec", "exploitation@client.ch", "Choix client"],
        ["Application ID du Service Principal", "GUID", "À créer, voir §2.6"],
    ],
    col_widths=[4.5, 6, 6],
)

add_warning(
    doc,
    "l'URL du workspace Databricks et l'URL du compte de stockage ADLS sont deux choses "
    "différentes. Renseigner l'une à la place de l'autre dans la configuration de la CLI est "
    "une erreur fréquente et le message d'erreur associé n'est pas explicite. Voir Annexe A.3.",
)

add_heading(doc, "2.2 Créer le compte de stockage et le container", 2)

doc.add_paragraph("Dans le portail Azure :")
numbered(doc, "Créer un compte de stockage de type StorageV2, avec Hierarchical namespace activé (obligatoire : ADLS Gen2).")
numbered(doc, "Choisir la même région que le workspace Databricks, pour éviter les frais de transfert inter-région.")
numbered(doc, "Redondance : GRS recommandé si la protection contre la perte d'une région est un objectif ; LRS suffit sinon.")
numbered(doc, "Créer un container, par exemple uc-backup.")

add_note(
    doc,
    "ne pas réutiliser le container qui héberge les données de production. L'intérêt d'un "
    "compte séparé est qu'une suppression ou une erreur de droits côté production ne touche "
    "pas le backup.",
)

add_heading(doc, "2.3 Créer le Storage Credential dans Unity Catalog", 2)

doc.add_paragraph(
    "Unity Catalog accède au stockage via un Storage Credential adossé à une Access "
    "Connector for Azure Databricks (identité managée). C'est la méthode recommandée par "
    "Microsoft : aucune clé ni secret n'est stocké."
)

numbered(doc, "Dans le portail Azure, créer une ressource Access Connector for Azure Databricks, dans la même région.")
numbered(doc, "Sur le compte de stockage, onglet Contrôle d'accès (IAM), attribuer le rôle Contributeur aux données Blob du stockage à l'identité managée de l'Access Connector.")
numbered(doc, "Dans Databricks, menu Catalog, External Data, Credentials, Create credential. Type : Azure Managed Identity. Renseigner l'ID de ressource de l'Access Connector.")

add_code(
    doc,
    "/subscriptions/<sub-id>/resourceGroups/<rg>/providers/\n"
    "  Microsoft.Databricks/accessConnectors/<nom-connector>",
)

add_warning(
    doc,
    "l'attribution du rôle IAM peut prendre jusqu'à 10 minutes pour se propager. Un échec "
    "d'accès immédiatement après la création n'est pas nécessairement une erreur de "
    "configuration : réessayer après quelques minutes avant d'investiguer.",
)

add_heading(doc, "2.4 Créer l'External Location", 2)

doc.add_paragraph(
    "L'External Location associe un chemin de stockage au Storage Credential créé à l'étape "
    "précédente. Sans elle, les notebooks ne peuvent pas écrire dans le container."
)

add_code(
    doc,
    "CREATE EXTERNAL LOCATION IF NOT EXISTS `drbackup-location`\n"
    "URL 'abfss://uc-backup@stclientdrbackup.dfs.core.windows.net/'\n"
    "WITH (STORAGE CREDENTIAL `drbackup-credential`);",
)

doc.add_paragraph("Vérifier immédiatement que l'accès fonctionne, depuis un notebook :")

add_code(
    doc,
    'dbutils.fs.ls("abfss://uc-backup@stclientdrbackup.dfs.core.windows.net/")',
)

add_heading(doc, "2.5 Accorder les permissions Unity Catalog", 2)

doc.add_paragraph(
    "Le principal qui exécute les jobs (Service Principal, voir §2.6) doit disposer des "
    "droits suivants :"
)

add_table(
    doc,
    ["Objet", "Permission", "Pourquoi"],
    [
        ["External Location de backup", "CREATE EXTERNAL TABLE, READ FILES, WRITE FILES", "Écrire les clones Delta"],
        ["Catalogs à sauvegarder", "USE CATALOG, USE SCHEMA, BROWSE, SELECT, READ VOLUME, EXECUTE",
         "Lire tables, volumes (fichiers) et fonctions ; droits vérifiés par dr-backup-grants-sync (§8)"],
        ["Catalog system", "USE CATALOG",
         "Lire information_schema, sur lequel s'appuie le tri tables / vues"],
    ],
    col_widths=[5, 6.5, 5],
)

add_code(
    doc,
    "GRANT CREATE EXTERNAL TABLE, READ FILES, WRITE FILES\n"
    "  ON EXTERNAL LOCATION `drbackup-location` TO `<application-id-du-sp>`;\n\n"
    "GRANT USE CATALOG, USE SCHEMA, BROWSE, SELECT, READ VOLUME, EXECUTE\n"
    "  ON CATALOG `<catalog-a-sauvegarder>` TO `<application-id-du-sp>`;\n\n"
    "GRANT USE CATALOG ON CATALOG `system` TO `<application-id-du-sp>`;",
)

add_note(
    doc,
    "sans USE CATALOG sur system, chaque lecture d'information_schema échoue "
    "(INSUFFICIENT_PERMISSIONS). Le backup lit alors le type des tables via l'API Unity Catalog, "
    "plus lentement : un appel par schéma. Le job dr-backup-grants-sync vérifie ce droit.",
)

add_note(
    doc,
    "répéter le second GRANT pour chaque catalog à sauvegarder. Un catalog auquel le "
    "principal n'a pas accès est simplement absent du backup, sans erreur bloquante — d'où "
    "l'importance de la vérification du §7.",
)

doc.add_paragraph(
    "Les droits accordés sur un catalog couvrent tout son contenu, y compris les objets créés plus "
    "tard. Pour qu'un nouveau catalog ne soit pas oublié, le job dr-backup-grants-sync compare "
    "chaque jour les droits du compte de backup à ceux requis (variables backup_principal, "
    "backup_location, grants_sync_mode du bundle) : en mode report il échoue et notifie en cas "
    "d'écart, en mode apply il accorde les droits manquants. Il s'exécute avec l'identité qui "
    "déploie le bundle, qui doit être admin du metastore."
)

add_heading(doc, "2.6 Créer le Service Principal", 2)

doc.add_paragraph(
    "Les jobs planifiés ne doivent pas dépendre d'un compte nominatif : le départ de la "
    "personne concernée interromprait les sauvegardes. Un Service Principal est donc requis."
)

doc.add_paragraph(
    "Deux types de Service Principal conviennent. Le choix détermine le secret utilisé, et "
    "donc la configuration de la CLI au §4.3 — les deux ne se configurent pas de la même "
    "manière."
)

add_table(
    doc,
    ["Type", "Créé depuis", "Droits requis"],
    [
        ["Géré par Databricks", "Console de compte Databricks", "Administrateur Databricks uniquement"],
        ["Adossé à Microsoft Entra ID", "Portail Azure, App registration", "Administrateur Microsoft Entra ID"],
    ],
    col_widths=[4, 6, 6],
)

add_note(
    doc,
    "un Service Principal géré par Databricks suffit ici, et évite de dépendre d'un "
    "administrateur Azure. L'accès au stockage ne passe pas par l'identité du Service "
    "Principal mais par le Storage Credential adossé à l'Access Connector (§2.3) : le Service "
    "Principal n'a donc besoin d'aucune identité côté Azure.",
)

add_heading(doc, "A — Option 1 : Service Principal géré par Databricks", 3)
numbered(doc, "Console de compte Databricks (accounts.azuredatabricks.net), onglet User management, Service principals, Add service principal.")
numbered(doc, "Choisir Databricks managed. Nom, par exemple sp-databricks-dr-backup.")
numbered(doc, "Ouvrir le Service Principal créé, onglet Secrets, Generate secret. Relever le Client ID et le Secret : le secret n'est affiché qu'une seule fois et ne peut pas être relu ensuite.")
numbered(doc, "Onglet Workspaces, affecter le Service Principal au workspace concerné.")

add_note(
    doc,
    "ce couple Client ID / Secret se configure avec les champs client_id et client_secret "
    "(§4.3, variante A).",
)

add_heading(doc, "B — Option 2 : Service Principal adossé à Microsoft Entra ID", 3)
numbered(doc, "Portail Azure, Microsoft Entra ID, App registrations, New registration.")
numbered(doc, "Nom, par exemple sp-databricks-dr-backup. Type de compte : single tenant.")
numbered(doc, "Relever l'Application (client) ID et le Directory (tenant) ID.")
numbered(doc, "Onglet Certificates & secrets, New client secret. Relever la valeur immédiatement : elle n'est plus affichée ensuite.")
numbered(doc, "Dans Databricks, console d'administration du workspace, Identity and access, Service principals, Add service principal, puis renseigner l'Application ID.")

add_note(
    doc,
    "ce triplet se configure avec les champs azure_client_id, azure_client_secret et "
    "azure_tenant_id (§4.3, variante B), et non avec client_id / client_secret.",
)

add_heading(doc, "C — Droits à accorder, quelle que soit l'option retenue", 3)
numbered(doc, "Entitlement Workspace access sur le Service Principal, dans la console d'administration du workspace.")
numbered(doc, "Ajouter le Service Principal au groupe admins du workspace (console d'administration du workspace, "
              "Identity and access, Groups, admins). Admin du workspace seulement : ni admin du compte, ni admin du "
              "metastore ; les droits Unity Catalog restent ceux du §2.5.")
numbered(doc, "Permission Can manage sur les jobs après déploiement, ou déclarer le Service Principal propriétaire des jobs.")
numbered(doc, "GRANT du §2.5 sur l'External Location et sur chaque catalog à sauvegarder, en utilisant le Client ID (ou l'Application ID) comme principal.")

add_note(
    doc,
    "pourquoi admin du workspace : les API des repos, jobs et pipelines, et le parcours des dossiers des "
    "utilisateurs, ne renvoient que ce que le compte a le droit de voir, sans erreur. Sans ce droit, "
    "l'export du workspace est partiel en silence (constaté en datalab : aucun repo ni pipeline exporté). "
    "L'alternative, accorder CAN VIEW / CAN MANAGE objet par objet, demande elle-même une identité admin et "
    "rate les objets créés entre deux passages. 05_workspace_config vérifie ce droit à chaque exécution et "
    "avertit s'il manque.",
)

add_note(
    doc,
    "si le Service Principal n'est pas encore disponible côté Azure, il est possible de "
    "réaliser un déploiement de test avec une authentification utilisateur : voir Annexe B. "
    "Cette voie est acceptable pour valider un environnement, pas pour un usage planifié.",
)

add_heading(doc, "2.7 Installer la CLI Databricks", 2)

add_code(
    doc,
    "# Windows\nwinget install Databricks.DatabricksCLI\n\n"
    "# macOS / Linux\nbrew tap databricks/tap && brew install databricks\n\n"
    "# Verification : version 0.2xx ou superieure requise pour les bundles\ndatabricks --version",
)

add_warning(
    doc,
    "les versions 0.17 et antérieures de la CLI (ancienne implémentation Python) ne "
    "supportent pas les Asset Bundles. La commande databricks bundle est absente : c'est le "
    "symptôme d'une CLI trop ancienne.",
)

doc.add_page_break()


# ── 3. Phase 1 — Audit ────────────────────────────────────────────────────────

add_heading(doc, "3. Phase 1 — Audit de l'environnement", 1)

doc.add_paragraph(
    "Cette phase est en lecture seule. Elle mesure le volume à sauvegarder et, surtout, "
    "identifie les tables qui doivent être optimisées avant le premier backup. Elle "
    "conditionne la réussite de la suite : sur un environnement volumineux et fragmenté, un "
    "premier backup lancé sans optimisation préalable ne se termine pas dans la fenêtre "
    "allouée."
)

add_heading(doc, "3.1 Importer et exécuter le notebook d'audit", 2)

numbered(doc, "Importer diag_01_audit.py dans le workspace (menu Workspace, Import, File).")
numbered(doc, "Attacher un cluster en mode d'accès Standard ou Dédié, runtime 14.3 LTS ou supérieur.")
numbered(doc, "Exécuter le notebook. Les paramètres par défaut conviennent dans la majorité des cas.")

add_table(
    doc,
    ["Paramètre", "Défaut", "Rôle"],
    [
        ["max_parallel", "8", "Threads parallèles pour l'inventaire"],
        ["optimize_files_per_gb", "50", "Seuil de fichiers par Go au-delà duquel OPTIMIZE est recommandé"],
        ["optimize_files_min", "100", "Nombre de fichiers minimum, évite les faux positifs sur petites tables"],
        ["output_json", "false", "Sortie JSON complète"],
        ["measure_volumes", "true", "Mesure du contenu des volumes managés (fichiers, taille, changements sur 24 h)"],
    ],
    col_widths=[5, 2.5, 9],
)

doc.add_paragraph(
    "Exécuter l'audit avec l'identité du job de backup (ou un admin du metastore) : sa dernière "
    "section liste les catalogs que cette identité ne peut pas lire — ils ne seraient pas "
    "sauvegardés — et, à part, les catalogs fédérés et Delta Sharing, hors périmètre par conception."
)

add_heading(doc, "3.2 Interpréter le ratio fichiers par Go", 2)

doc.add_paragraph(
    "Le DEEP CLONE copie fichier par fichier. Sa durée dépend donc davantage du nombre de "
    "fichiers que du volume total. C'est le point le plus important de cette phase."
)

add_table(
    doc,
    ["Ratio fichiers/Go", "Diagnostic", "Action"],
    [
        ["4 à 10", "Optimal (fichiers d'environ 128 Mo)", "Aucune"],
        ["10 à 50", "Acceptable", "OPTIMIZE souhaitable, non bloquant"],
        ["Supérieur à 50", "Critique", "OPTIMIZE obligatoire avant le premier backup"],
    ],
    col_widths=[4, 6, 6],
)

doc.add_paragraph("Mesure réelle relevée sur une table de 28 Go fortement fragmentée :")

add_table(
    doc,
    ["", "Avant OPTIMIZE", "Après OPTIMIZE"],
    [
        ["Nombre de fichiers", "346 397", "6 570 (-98 %)"],
        ["Durée du DEEP CLONE", "Plusieurs heures", "134 secondes"],
    ],
    col_widths=[5, 5.5, 5.5],
)

add_heading(doc, "3.3 Optimiser les tables signalées", 2)

add_code(
    doc,
    "OPTIMIZE `catalog`.`schema`.`table`;\n\n"
    "-- Pour eviter la refragmentation sur les tables actives :\n"
    "ALTER TABLE `catalog`.`schema`.`table` SET TBLPROPERTIES (\n"
    "  'delta.autoOptimize.optimizeWrite' = 'true',\n"
    "  'delta.autoOptimize.autoCompact'   = 'true'\n"
    ");",
)

add_note(
    doc,
    "l'OPTIMIZE est une opération coûteuse mais qui ne se paie qu'une fois, et qui bénéficie "
    "aussi aux requêtes de production. Le planifier sur un créneau creux, idéalement le "
    "dimanche soir.",
)

add_heading(doc, "3.4 Rapport de couverture du backup", 2)

doc.add_paragraph(
    "Le notebook diag_03_backup_coverage.py inventorie tous les objets du metastore (catalogs, "
    "schémas, tables, volumes, fonctions, modèles, external locations, connexions, partages) et "
    "du workspace (jobs, pipelines, dossiers), et indique pour chacun s'il est restaurable par le "
    "backup, par l'infrastructure as code, par un autre moyen, ou pas du tout. Il est en lecture "
    "seule et produit un rapport HTML et un fichier Excel."
)

add_table(
    doc,
    ["Paramètre", "Rôle"],
    [
        ["backup_principal", "Groupe ou service principal du backup : vérifie qu'il a les droits sur chaque objet, "
                             "y compris ceux hérités de ses groupes (vide = non vérifié)"],
        ["backup_root", "Racine du backup : contrôle le résultat du dernier backup réel et détecte la version déployée"],
        ["meta_root", "Racine de l'inventaire de couverture écrit par le daily. Renseigné, le rapport lit uniquement "
                      "cet inventaire et ignore backup_root (voir « Produire le rapport sans accès au stockage du backup »)"],
        ["backup_version", "auto (détectée depuis backup_root ou l'inventaire), v4.1 ou v4.2 : règles de couverture appliquées"],
        ["iac_identities", "Identités qui déploient l'IaC : les objets qu'elles ont créés sont classés « as code »"],
        ["iac_file", "Liste optionnelle d'objets gérés en code, un nom complet par ligne"],
        ["excluded_catalogs", "Catalogs exclus volontairement (tests, bacs à sable)"],
        ["count_workspace_objects", "Compter les notebooks et fichiers par dossier du workspace (plus long)"],
        ["output_dir", "Dossier du workspace où écrire le HTML et l'Excel (vide = dossier personnel)"],
    ],
    col_widths=[4, 12],
)

add_note(
    doc,
    "à exécuter avec un compte admin du metastore, qui voit tous les objets. Toujours renseigner "
    "backup_root ou meta_root : sans eux, le rapport ne peut pas déterminer la version déployée et applique par "
    "prudence les règles de la v4.1, qui classent à tort volumes, fonctions et pipelines en « non couvert ».",
)

doc.add_paragraph(
    "Deux façons de le produire : à la demande, en ouvrant le notebook avec un compte admin du "
    "metastore ; ou par le job dr-backup-coverage-report, livré en pause, planifié le 1er de chaque "
    "mois à 06:00 UTC (après le snapshot mensuel). Le job s'exécute avec l'identité qui déploie le "
    "bundle, qui doit être admin du metastore, et écrit un rapport daté dans le dossier "
    "coverage_output_dir (par défaut /Workspace/Shared/dr-backup-rapports)."
)

add_heading(doc, "Produire le rapport sans accès au stockage du backup", 3)

doc.add_paragraph(
    "Si un même compte ne peut pas à la fois voir tout le catalogue et lire le stockage du backup, renseigner "
    "la variable meta_root (§4.2) : un emplacement distinct de backup_root, couvert par sa propre External "
    "Location. À la fin de chaque daily, l'orchestrateur y écrit coverage_inventory.json, résumé de ce que le "
    "backup contient (statut de chaque table, noms des objets dont la définition est exportée, jobs, "
    "pipelines, objets du workspace), sans données ni définitions. Le rapport lit alors uniquement ce fichier."
)

add_table(
    doc,
    ["Compte", "Droits sur l'External Location de meta_root", "Droits sur celle de backup_root"],
    [
        ["Compte de backup (daily)", "READ FILES, WRITE FILES", "READ FILES, WRITE FILES (inchangé)"],
        ["Compte qui produit le rapport", "READ FILES", "Aucun"],
    ],
    col_widths=[4.5, 6, 5.5],
)

doc.add_paragraph(
    "L'inventaire est réécrit à chaque daily : le rapport s'appuie sur le dernier backup terminé. Si l'étape "
    "coverage_inventory du daily échoue, le run passe en « degraded » et l'inventaire précédent reste en place ; "
    "le rapport signale un inventaire de plus de 2 jours. Si l'inventaire est illisible, le rapport le signale "
    "et s'en tient au calcul des droits."
)

add_heading(doc, "Lire le rapport", 3)

doc.add_paragraph(
    "L'en-tête indique les règles appliquées (« règles du backup v4.2 · dernier backup … ») puis les "
    "points d'attention : version, objets inaccessibles au compte de backup, tables protégées du périmètre, droit "
    "manquant sur le catalog system. Viennent ensuite une synthèse par type et par catalog, puis le "
    "détail objet par objet (onglet de détail de l'Excel), dont voici les colonnes :"
)

add_table(
    doc,
    ["Colonne", "Signification"],
    [
        ["Définition", "Comment la définition est restaurée : Script backup, As code, Autre moyen, Non couvert"],
        ["Données", "Comment les données sont restaurées (mêmes valeurs ; — = sans objet, par exemple une vue)"],
        ["As code", "Oui si l'objet a été créé par une identité IaC ou figure dans iac_file"],
        ["Accès backup", "Oui / NON : droits du compte de backup sur l'objet ; — = non vérifié (backup_principal vide)"],
        ["Dernier backup", "Résultat de la table au dernier backup : success, skipped (non clonable), error, absent (pas dans la liste du jour)"],
        ["Verdict", "Synthèse, voir ci-dessous"],
        ["Explication", "Pourquoi ce verdict, et ce qu'il faut faire le cas échéant"],
    ],
    col_widths=[3.5, 12.5],
)

add_table(
    doc,
    ["Verdict", "Signification", "Action"],
    [
        ["✅ Sauvegardé et restaurable", "Définition et données couvertes par le backup", "Aucune"],
        ["🔵 As code (IaC)", "Recréé par Terraform ou le bundle", "Vérifier que l'IaC est à jour"],
        ["⚪ Autre moyen", "Couvert hors backup : Git, recalcul d'un pipeline, données dans la source", "Documenter le moyen au plan de reprise"],
        ["⚪ Nouveau (après le dernier backup)", "Créé après le dernier backup : sauvegardé au prochain", "Aucune"],
        ["🟡 Partiel", "Définition couverte, données non (format non clonable, table protégée)", "Plan de reconstruction (§9.3)"],
        ["🔴 Couvert mais inaccessible au backup", "Prévu par le script, mais le compte de backup n'a pas les droits", "Accorder les droits (§2.5, job dr-backup-grants-sync)"],
        ["🔴 Échec au dernier backup", "Table en erreur au dernier backup", "Lire la cause dans le rapport du backup du jour"],
        ["🔴 Absent du dernier backup", "Objet existant avant le dernier backup mais absent de celui-ci, sans cause visible dans les droits", "Vérifier que le compte de backup le voit ; jobs, pipelines, repos, dossiers utilisateurs : compte admin du workspace (§2.6)"],
        ["🔴 Non couvert", "Ni le backup ni l'IaC ne le recréent", "Le couvrir en IaC, ou accepter le risque"],
        ["⚫ Exclu volontairement", "Catalog listé dans excluded_catalogs", "Aucune"],
    ],
    col_widths=[4.5, 6.5, 5],
)

doc.add_paragraph(
    "Le contenu du dernier backup (daily indiqué par latest.json) prime sur le calcul des droits, pour tous les "
    "objets : tables (manifest du clone), catalogs, schémas, tables, vues, volumes et fonctions (fichiers "
    "uc_metadata/*.sql), jobs (jobs/jobs_all.json), pipelines (pipelines/pipelines_all.json) et dossiers du "
    "workspace (workspace/manifest.json). Un objet présent dans le backup est sauvegardé, même si le calcul ne "
    "retrouve pas ses droits (hérités d'un MANAGE, d'un propriétaire parent…). Un objet absent est « Absent du "
    "dernier backup », ou « Couvert mais inaccessible » si le calcul des droits explique l'absence, ou « Nouveau » "
    "s'il a été créé après le backup. Si un fichier du backup est illisible, le rapport le signale et revient au "
    "calcul des droits pour ce type d'objet. Lancer le rapport après la fin du daily pour qu'il s'appuie sur le "
    "backup du jour ; lancé pendant un daily, il s'appuie sur le précédent. L'en-tête indique la date et le statut "
    "du backup de référence ; un avertissement signale un backup de plus de 2 jours. La synthèse distingue les "
    "tables, vues, metric views, vues matérialisées et tables étrangères : les vues n'ont pas de données, leur "
    "définition est sauvegardée."
)

add_heading(doc, "3.5 Visibilité des tables protégées pour le compte de backup", 2)

doc.add_paragraph(
    "DEEP CLONE refuse les tables portant un filtre de lignes ou un masque de colonnes, quel que soit le "
    "compte : leurs données ne sont pas sauvegardées (verdict « Partiel » du §3.4). Pour savoir si une "
    "copie par lecture de ces tables serait possible, le notebook diag_04_protected_tables.py appelle "
    "chaque fonction de filtre et de masque avec des valeurs de test, sous l'identité qui l'exécute."
)

add_warning(
    doc,
    "le résultat vaut pour le compte qui exécute le notebook. Le lancer sous l'identité du job de "
    "backup : Workflows → créer un job à une tâche (notebook diag_04_protected_tables), puis dans les "
    "paramètres du job, « Run as » = le service principal du backup. Lancé avec un compte "
    "administrateur, il indiquerait ce que voit cet administrateur, pas le backup.",
)

add_table(
    doc,
    ["Paramètre", "Rôle"],
    [
        ["catalog_filter", "Catalogs à contrôler, séparés par des virgules (vide = tous)"],
        ["output_dir", "Dossier du workspace où écrire un rapport HTML (vide = résultat affiché seulement)"],
    ],
    col_widths=[4, 12],
)

doc.add_paragraph("Prérequis : USE CATALOG sur le catalog system et EXECUTE sur les fonctions de filtre et de masque.")

add_table(
    doc,
    ["Verdict", "Signification"],
    [
        ["COMPLETE", "Le compte voit toutes les lignes et les valeurs réelles : une copie par lecture serait complète"],
        ["LIGNES_FILTREES", "Le filtre cache des lignes à ce compte : une copie serait incomplète"],
        ["VALEURS_MASQUEES", "Des colonnes sont masquées pour ce compte : une copie contiendrait des valeurs masquées"],
        ["INDETERMINE", "Une fonction n'a pas pu être appelée (droit EXECUTE, type non testable) : vérifier à la main"],
    ],
    col_widths=[4, 12],
)

add_note(
    doc,
    "is_account_group_member() teste un groupe du compte Databricks, pas un groupe local au "
    "workspace. Une exemption écrite is_account_group_member('admins') ne s'applique pas à un membre "
    "du groupe admins du workspace. Pour exempter le compte de backup, utiliser un groupe de compte.",
)

doc.add_paragraph("Vérification manuelle d'une table, avec un compte administrateur :")

add_code(
    doc,
    "SELECT * FROM system.information_schema.row_filters   WHERE table_name = '<table>';\n"
    "SELECT * FROM system.information_schema.column_masks  WHERE table_name = '<table>';\n"
    "DESCRIBE FUNCTION EXTENDED <catalog>.<schema>.<fonction>;",
)

doc.add_page_break()


# ── 4. Phase 2 — Déploiement ──────────────────────────────────────────────────

add_heading(doc, "4. Phase 2 — Déploiement de la solution", 1)

add_heading(doc, "4.1 Extraire la livraison", 2)

doc.add_paragraph("L'archive fournie par KeyIT contient :")

add_code(
    doc,
    "databricks.yml            definition des jobs (Asset Bundle)\n"
    "notebooks/                pipeline de backup et de restauration\n"
    "lib/                      modules partages (DDL volumes/fonctions, diff, rapport, templates)\n"
    "scripts/                  utilitaires de restauration hors Databricks\n"
    "docs/                     guide de deploiement, runbook de restauration, notes de version\n"
    "tests/                    tests unitaires et simulations (hors Databricks)\n"
    "requirements-dev.txt      dependances des tests (pytest)\n"
    "pyproject.toml            configuration de pytest",
)

add_warning(
    doc,
    "le dossier lib/ est indispensable : les notebooks d'export (01, 03, 04, 05, 14) et de "
    "restauration (08, 09, 12, 13, 15) en dépendent. Le bundle le déploie à côté des notebooks et "
    "les jobs le trouvent automatiquement : aucun chemin à renseigner. Une extraction partielle de "
    "l'archive fait échouer le diff, le rapport, l'export du workspace et la copie des fichiers des "
    "volumes, et le backup "
    "des définitions de volumes et fonctions est sauté (avertissement dans la sortie de "
    "01_uc_metadata).",
)

add_heading(doc, "Rejouer les tests", 3)

doc.add_paragraph(
    "Les tests vérifient les règles du backup, de la restauration et du rapport de couverture. Ils s'exécutent "
    "sur un poste avec Python 3.10 ou plus, sans connexion à Databricks, depuis le dossier DR_Backup :"
)

add_code(
    doc,
    "pip install -r requirements-dev.txt\n"
    "python -m pytest\n"
    "python tests/simulation/sim_01.py\n"
    "python tests/simulation/sim_05.py\n"
    "python tests/simulation/sim_diag03.py",
)

doc.add_paragraph(
    "pytest doit terminer sans échec ; chaque simulation exécute un notebook entier contre un faux Spark et "
    "une fausse API, et affiche des lignes [SIM OK]. Le dossier tests/ n'est pas nécessaire au fonctionnement "
    "des jobs."
)

add_heading(doc, "4.2 Adapter databricks.yml", 2)

doc.add_paragraph(
    "Les valeurs suivantes sont à adapter à l'environnement cible. Le reste peut rester en "
    "configuration par défaut."
)

add_table(
    doc,
    ["Variable", "Valeur à renseigner"],
    [
        ["backup_root (dans chaque cible)", "abfss://<container>@<compte>.dfs.core.windows.net/backup — les cibles "
                                           "redéfinissent cette variable : la renseigner sous targets.<cible>.variables"],
        ["meta_root", "Facultatif : abfss://<container>@<compte>.dfs.core.windows.net/meta — emplacement distinct de "
                      "backup_root où le daily écrit l'inventaire lu par le rapport de couverture (§3.4). Vide = non utilisé"],
        ["notification_email", "Adresse destinataire des alertes d'échec"],
        ["workspace.host (par cible)", "URL du workspace Databricks"],
        ["backup_principal", "Groupe ou service principal du backup (job dr-backup-grants-sync, §8) : "
                             "obligatoire, le job échoue s'il est vide"],
        ["backup_location", "Nom de l'External Location du backup (§2.4)"],
        ["grants_sync_mode", "report (défaut) puis apply une fois le premier constat validé (§8)"],
        ["coverage_output_dir", "Dossier du workspace des rapports de couverture (défaut /Workspace/Shared/dr-backup-rapports)"],
        ["iac_identities", "Facultatif : identités qui déploient l'IaC, pour classer leurs objets « as code » (§3.4)"],
    ],
    col_widths=[5, 11],
)

add_code(
    doc,
    "variables:\n"
    "  backup_root:\n"
    "    default: \"abfss://uc-backup@stclientdrbackup.dfs.core.windows.net/backup\"\n"
    "  notification_email:\n"
    "    default: \"exploitation@client.ch\"\n\n"
    "  backup_principal:\n"
    "    default: \"dr-backup-readers\"\n"
    "  backup_location:\n"
    "    default: \"drbackup-location\"\n\n"
    "targets:\n"
    "  prod:\n"
    "    mode: production\n"
    "    workspace:\n"
    "      host: https://adb-1234567890123456.7.azuredatabricks.net\n"
    "    variables:\n"
    "      backup_root: \"abfss://uc-backup@stclientdrbackup.dfs.core.windows.net/backup\"",
)

add_heading(doc, "4.3 Configurer l'authentification de la CLI", 2)

doc.add_paragraph(
    "La CLI lit ses identifiants dans un fichier de profils. Chaque profil est une section "
    "indépendante : ajouter un profil ne modifie jamais les autres."
)

add_code(doc, "# Emplacement\n# Linux / macOS : ~/.databrickscfg\n# Windows       : %USERPROFILE%\\.databrickscfg")

add_warning(
    doc,
    "les champs à renseigner dépendent du type de Service Principal choisi au §2.6. Un secret "
    "Microsoft Entra ID placé dans les champs client_id / client_secret produit une erreur 401 "
    "à l'authentification. Voir Annexe A.8.",
)

add_heading(doc, "Variante A — Service Principal géré par Databricks (§2.6, option 1)", 3)

add_code(
    doc,
    "[prod]\n"
    "host          = https://adb-1234567890123456.7.azuredatabricks.net\n"
    "client_id     = <client-id-du-service-principal>\n"
    "client_secret = <secret-genere-dans-databricks>",
)

add_heading(doc, "Variante B — Service Principal Microsoft Entra ID (§2.6, option 2)", 3)

add_code(
    doc,
    "[prod]\n"
    "host                = https://adb-1234567890123456.7.azuredatabricks.net\n"
    "azure_client_id     = <application-id>\n"
    "azure_client_secret = <client-secret-entra-id>\n"
    "azure_tenant_id     = <directory-tenant-id>",
)

add_warning(
    doc,
    "le champ host attend l'URL du workspace Databricks, jamais celle du compte de stockage. "
    "Voir Annexe A.3.",
)

add_heading(doc, "Vérifier la configuration", 3)

add_code(
    doc,
    "databricks auth profiles                    # le profil doit apparaitre Valid : YES\n"
    "databricks current-user me --profile prod\n"
    "databricks jobs list --profile prod         # confirme l'acces effectif au workspace",
)

doc.add_paragraph(
    "Pour un Service Principal, la réponse ne contient pas d'adresse e-mail : le champ "
    "userName vaut le Client ID. C'est le comportement attendu."
)

add_code(
    doc,
    "{\n"
    '  "active": true,\n'
    '  "displayName": "sp-databricks-dr-backup",\n'
    '  "userName": "12345678-90ab-cdef-1234-567890abcdef"\n'
    "}",
)

add_heading(doc, "Gérer plusieurs environnements sans risque d'erreur", 3)

doc.add_paragraph(
    "Lorsque plusieurs workspaces sont administrés depuis le même poste, le risque n'est pas "
    "que les profils interfèrent entre eux, mais d'exécuter une commande sur le mauvais. Trois "
    "précautions suffisent :"
)

bullet(doc, "Nommer les profils par environnement explicite (client-prod, client-test) plutôt que prod ou dev, ambigus dès le deuxième projet.")
bullet(doc, "Ne pas définir de profil par défaut : une commande sans --profile échouera franchement, au lieu de s'exécuter sur un workspace choisi implicitement.")
bullet(doc, "Associer le profil à la cible directement dans databricks.yml, ce qui rend le --profile inutile et protège contre l'erreur de cible.")

add_code(
    doc,
    "targets:\n"
    "  prod:\n"
    "    workspace:\n"
    "      host: https://adb-1234567890123456.7.azuredatabricks.net\n"
    "      profile: client-prod",
)

add_note(
    doc,
    "avec cette déclaration, la CLI refuse de déployer si le host du profil ne correspond pas "
    "à celui déclaré dans la cible. C'est le garde-fou le plus efficace contre un déploiement "
    "sur le mauvais workspace.",
)

add_warning(
    doc,
    "les variables d'environnement DATABRICKS_HOST et DATABRICKS_TOKEN sont prioritaires sur "
    "le fichier de profils. Définies de façon permanente, elles détournent silencieusement "
    "toutes les commandes, y compris celles des autres projets. Ne les utiliser que dans un "
    "terminal ponctuel.",
)

add_heading(doc, "4.4 Tester la connectivité de bout en bout", 2)

doc.add_paragraph(
    "Le notebook diag_02_connectivity.py valide la chaîne complète : accès à l'External "
    "Location, écriture, DEEP CLONE réel puis nettoyage. Il n'écrit que dans un sous-dossier "
    "_diag_test/ qu'il supprime en fin d'exécution."
)

add_table(
    doc,
    ["Paramètre", "Valeur"],
    [
        ["backup_root", "Obligatoire, même valeur que dans databricks.yml"],
        ["test_table", "Optionnel, vide pour sélection automatique de la plus petite table"],
    ],
    col_widths=[4, 12],
)

add_warning(
    doc,
    "ce notebook exige un cluster en mode d'accès Dédié (Single User). En mode Standard, "
    "l'écriture vers l'External Location échoue : le passage d'identité vers Unity Catalog "
    "n'est pas disponible dans ce mode.",
)

add_heading(doc, "4.5 Déployer le bundle", 2)

add_code(
    doc,
    "databricks bundle validate --target prod --profile prod\n"
    "databricks bundle deploy   --target prod --profile prod",
)

doc.add_paragraph("Le déploiement crée quatre jobs, tous en pause :")

add_table(
    doc,
    ["Job", "Rôle", "Planification"],
    [
        ["dr-backup-daily", "Sauvegarde quotidienne incrémentale, rétention, VACUUM", "01:00 UTC, en pause"],
        ["dr-backup-monthly", "Archive mensuelle complète par DEEP CLONE", "1er du mois, 02:00 UTC, en pause"],
        ["dr-backup-grants-sync", "Vérifie / accorde les droits du compte de backup (§8)", "00:30 UTC, en pause"],
        ["dr-backup-coverage-report", "Rapport de couverture, lecture seule (§3.4)", "1er du mois, 06:00 UTC, en pause"],
    ],
    col_widths=[4.5, 8, 3.5],
)

add_note(
    doc,
    "les jobs sont livrés en pause volontairement. Ils ne se déclencheront pas d'eux-mêmes "
    "avant l'activation décrite au §8, ce qui laisse le temps de valider le premier backup "
    "manuellement.",
)

add_warning(
    doc,
    "si bundle deploy échoue avec une erreur de connexion à registry.terraform.io, le "
    "problème est réseau et non lié à la solution. Un contournement est décrit en Annexe A.1.",
)

add_heading(doc, "4.6 Archivage des logs de cluster", 2)

doc.add_paragraph(
    "Les clusters des jobs sont créés à chaque exécution puis détruits : leurs logs "
    "disparaissent avec eux, et la sortie affichée dans l'interface est tronquée au-delà d'un "
    "certain volume. Pour permettre un diagnostic après coup, dr-backup-daily et dr-backup-monthly archivent "
    "automatiquement leurs logs."
)

add_code(
    doc,
    "cluster_log_conf:\n"
    "  dbfs:\n"
    "    destination: dbfs:/cluster-logs/dr-backup/daily",
)

add_table(
    doc,
    ["Job", "Destination"],
    [
        ["dr-backup-daily", "dbfs:/cluster-logs/dr-backup/daily"],
        ["dr-backup-monthly", "dbfs:/cluster-logs/dr-backup/monthly"],
    ],
    col_widths=[5, 11],
)

doc.add_paragraph(
    "Chaque exécution y dépose un sous-dossier daté contenant les journaux du driver "
    "(stdout, stderr, log4j). Consultation depuis un notebook :"
)

add_code(doc, 'dbutils.fs.ls("dbfs:/cluster-logs/dr-backup/daily")')

add_warning(
    doc,
    "cette destination doit être un chemin DBFS : le paramètre cluster_log_conf n'accepte pas "
    "d'URI abfss://. Si la politique du workspace interdit l'accès à DBFS, retirer les blocs "
    "cluster_log_conf de databricks.yml — les jobs fonctionnent sans, seul le diagnostic "
    "a posteriori est perdu.",
)

add_note(
    doc,
    "ces logs ne sont pas purgés automatiquement. Prévoir un nettoyage périodique si l'espace "
    "occupé devient un sujet.",
)

doc.add_page_break()


# ── 5. Premier backup ─────────────────────────────────────────────────────────

add_heading(doc, "5. Premier backup", 1)

add_heading(doc, "5.1 Dimensionner le cluster", 2)

doc.add_paragraph(
    "Le DEEP CLONE se parallélise sur les exécuteurs Spark. Le dimensionnement du cluster est "
    "donc le facteur déterminant de la durée du backup, en particulier lors du premier "
    "passage où toutes les tables sont copiées intégralement."
)

doc.add_paragraph("Mesures relevées sur un environnement de production comportant environ 4 800 tables :")

add_table(
    doc,
    ["Configuration", "Débit observé", "Conclusion"],
    [
        ["Single Node (aucun worker)", "environ 17 s par table", "1 072 tables traitées en 5 h, dépassement de la fenêtre"],
        ["4 workers Standard_DS4_v2", "environ 1,3 s par table", "2 352 tables traitées en 50 min"],
    ],
    col_widths=[5, 4, 7],
)

doc.add_paragraph(
    "La configuration livrée par défaut applique donc 4 workers Standard_DS4_v2 sur le job "
    "quotidien. Elle peut être réduite sur un environnement de petite taille :"
)

add_table(
    doc,
    ["Nombre de tables", "Configuration recommandée"],
    [
        ["Moins de 500", "Single Node acceptable"],
        ["500 à 5 000", "4 workers (configuration livrée)"],
        ["Plus de 5 000", "4 à 8 workers, à valider par le premier run"],
    ],
    col_widths=[5, 11],
)

add_warning(
    doc,
    "si le nombre de workers est ramené à 0, il faut aussi rétablir les paramètres de cluster "
    "mono-nœud (spark.master en local, profil singleNode, tag ResourceClass). Un cluster "
    "déclaré à 0 worker sans ces paramètres ne démarre pas.",
)

doc.add_paragraph(
    "Le driver est dimensionné à part : Standard_E8s_v3 (64 Go). Sa mémoire croît avec le nombre "
    "de tables traitées dans un même run, pas avec leur volume : sur un Standard_DS4_v2, elle "
    "saturait vers 4 000 tables (erreur GC overhead limit exceeded), et seule une seconde "
    "tentative aboutissait. La cause (un état Delta mis en cache par table, jamais libéré) est "
    "corrigée dans le notebook de copie ; le driver E8s_v3 reste une marge de sécurité. Les "
    "workers restent en Standard_DS4_v2."
)

add_heading(doc, "5.2 Durées attendues", 2)

add_table(
    doc,
    ["Exécution", "Ce qui est traité", "Durée typique"],
    [
        ["Premier run (J1)", "Toutes les tables, copie intégrale", "Plusieurs heures, proportionnel au volume"],
        ["Runs suivants (J2 et au-delà)", "Uniquement les tables modifiées depuis la veille", "30 min à 2 h"],
    ],
    col_widths=[4, 6, 6],
)

doc.add_paragraph(
    "L'écart entre les deux vient d'un mécanisme de détection de changement : avant chaque "
    "clone, la version Delta de la table source est comparée à celle enregistrée lors du "
    "dernier backup réussi. Si elle est identique, la table est ignorée. Sur un environnement "
    "où peu de tables changent, la réduction est considérable — un cycle mesuré sur 18 tables "
    "inchangées est passé de 2 minutes à 6 secondes."
)

add_heading(doc, "5.3 Comportement en cas d'interruption", 2)

doc.add_paragraph(
    "Un dépassement du délai maximal du job n'est pas une perte de travail. Deux mécanismes "
    "distincts assurent la reprise, selon le moment de la relance."
)

add_table(
    doc,
    ["Relance", "Mécanisme", "Effet"],
    [
        ["Le même jour", "Checkpoint écrit toutes les 50 tables ou toutes les 2 minutes dans "
                         "incremental/_checkpoints/{date}.json", "Au plus 50 tables recopiées"],
        ["Un jour plus tard", "Versions Delta déjà sauvegardées, enregistrées dans incremental/_last_versions.json", "Les tables déjà traitées sont ignorées"],
    ],
    col_widths=[3, 7.5, 5.5],
)

doc.add_paragraph(
    "Sur un environnement volumineux, un premier backup peut donc être étalé délibérément sur "
    "plusieurs nuits successives, sans jamais recloner ce qui est déjà sauvegardé."
)

add_heading(doc, "Forcer une reprise exacte", 3)

doc.add_paragraph(
    "Le checkpoint est indexé par date. Pour reprendre un run interrompu avec la précision de "
    "la table, relancer le job en renseignant la date de ce run plutôt que celle du jour, via "
    "« Run now with different parameters » :"
)

add_code(doc, "backup_date = 2026-08-06      # la date du run interrompu")

add_note(
    doc,
    "laissé vide, ce paramètre vaut la date du jour, ce qui est le comportement normal d'une "
    "exécution planifiée.",
)

add_warning(
    doc,
    "une archive mensuelle ne sert pas de point de départ à la sauvegarde quotidienne. Les "
    "deux écrivent dans des arborescences distinctes (snapshots/monthly/ et incremental/), et "
    "c'est cette indépendance qui protège l'archive d'une corruption de l'incrémental. Lancer "
    "un mensuel n'accélère donc pas le premier passage quotidien : seuls l'OPTIMIZE préalable "
    "(§3) et le dimensionnement du cluster (§5.1) agissent dessus.",
)

add_heading(doc, "5.4 Lancer le premier backup", 2)

add_code(doc, "databricks bundle run dr_backup_daily --target prod --profile prod")

doc.add_paragraph("Ou depuis l'interface : menu Workflows, job dr-backup-daily, Run now.")

add_table(
    doc,
    ["Paramètre", "Défaut", "Rôle"],
    [
        ["backup_root", "valeur de databricks.yml", "Racine de stockage du backup"],
        ["retain_daily", "30", "Fenêtre de restauration point-in-time, en jours"],
        ["retain_monthly", "3", "Nombre d'archives mensuelles conservées"],
        ["max_parallel", "8", "Opérations simultanées : clones et VACUUM"],
        ["vacuum_dow", "7", "Jour du VACUUM, 7 = dimanche (voir §6.3)"],
        ["backup_date", "vide", "Vide = date du jour. À renseigner pour reprendre un run interrompu (voir §5.3)"],
        ["dry_run", "false", "Simule la rétention, la purge et la copie des fichiers de volumes ; la "
                             "copie des tables et l'export s'exécutent normalement"],
    ],
    col_widths=[4, 3.5, 8.5],
)

doc.add_page_break()


# ── 6. Rétention ──────────────────────────────────────────────────────────────

add_heading(doc, "6. Politique de rétention", 1)

add_heading(doc, "6.1 Niveaux configurés", 2)

add_table(
    doc,
    ["Niveau", "Mécanisme", "Rétention par défaut", "Restauration possible"],
    [
        ["Quotidien", "Historique Delta de incremental/", "30 jours", "N'importe quel instant des 30 derniers jours"],
        ["Mensuel", "DEEP CLONE vers snapshots/monthly/", "3 mois", "État du dernier backup quotidien terminé au lancement (le 1er du mois s'il est lancé après le daily)"],
    ],
    col_widths=[3, 4.5, 3.5, 5],
)

add_heading(doc, "6.2 Pourquoi il n'y a pas de niveau hebdomadaire", 2)

doc.add_paragraph(
    "Un niveau hebdomadaire existait dans les versions antérieures, sous forme de SHALLOW "
    "CLONE. Unity Catalog restreint désormais cette opération aux tables managées par le "
    "catalog, ce qui exclut par construction les tables de backup, référencées par chemin de "
    "stockage. Le message d'erreur correspondant est :"
)

add_code(doc, "CANNOT_SHALLOW_CLONE_NON_UC_MANAGED_TABLE_AS_SOURCE_OR_TARGET")

doc.add_paragraph(
    "Le remplacer par un DEEP CLONE aurait représenté une copie complète chaque semaine, soit "
    "un coût de calcul du même ordre que l'archive mensuelle. Le niveau hebdomadaire a donc "
    "été supprimé et la rétention quotidienne portée de 15 à 30 jours pour compenser la "
    "granularité perdue. La couverture réelle de restauration est inchangée, voire meilleure."
)

add_note(
    doc,
    "seul le niveau hebdomadaire était concerné. L'incrémental quotidien, l'archive mensuelle "
    "et la restauration reposent sur DEEP CLONE, non soumis à cette restriction.",
)

add_heading(doc, "6.3 Purge effective des fichiers (VACUUM)", 2)

doc.add_paragraph(
    "Les propriétés de rétention Delta définissent un seuil de sécurité : elles empêchent la "
    "suppression de fichiers encore nécessaires, mais ne suppriment rien d'elles-mêmes. Sans "
    "commande VACUUM, le stockage croît indéfiniment. L'étape 6.5 du notebook de rétention "
    "exécute donc un VACUUM sur chaque table de incremental/."
)

doc.add_paragraph("Le VACUUM est appelé sans clause RETAIN explicite, afin de toujours respecter le seuil configuré et de ne jamais raccourcir la fenêtre de restauration annoncée.")

add_heading(doc, "Fréquence : hebdomadaire, et pourquoi", 3)

doc.add_paragraph(
    "Le VACUUM doit lister récursivement tous les fichiers de chaque table pour les comparer au "
    "journal des transactions. Ce coût est payé intégralement même lorsque rien n'est à "
    "supprimer. Mesure relevée en production avant ajustement :"
)

add_table(
    doc,
    ["Mesure", "Valeur"],
    [
        ["Tables traitées", "2 398"],
        ["Durée de l'étape", "2 h 40, soit plus de la moitié du backup quotidien"],
        ["Fichiers effectivement supprimés", "0"],
    ],
    col_widths=[6, 10],
)

doc.add_paragraph(
    "Un VACUUM hebdomadaire purge exactement autant qu'un VACUUM quotidien : il rattrape "
    "plusieurs jours en une fois. La fréquence est donc réglée sur une exécution par semaine, "
    "et l'étape est parallélisée sur max_parallel."
)

add_table(
    doc,
    ["Paramètre", "Défaut", "Rôle"],
    [
        ["vacuum_dow", "7", "Jour d'exécution : 1 = lundi … 7 = dimanche. 0 = tous les jours"],
        ["enable_vacuum", "true", "Désactivation complète. Vaut false dans le job mensuel, qui ne doit pas dupliquer le VACUUM du quotidien"],
    ],
    col_widths=[4, 2.5, 9.5],
)

add_warning(
    doc,
    "ne pas chercher à restreindre le VACUUM aux seules tables modifiées dans la journée. Un "
    "fichier devient éligible à la suppression lorsqu'il dépasse le seuil de rétention, pas "
    "lorsque la table change : une table restée statique depuis 40 jours a des fichiers qui "
    "franchissent le seuil aujourd'hui sans qu'elle ait bougé. Ils ne seraient alors jamais "
    "purgés.",
)

add_note(
    doc,
    "les six autres nuits, l'étape affiche « VACUUM ignoré » suivi du jour planifié. C'est le "
    "comportement attendu, pas une étape manquante.",
)

add_warning(
    doc,
    "lors des premières exécutions, le VACUUM rapporte 0 fichier supprimé. C'est le résultat "
    "attendu et non un dysfonctionnement : aucun fichier n'est encore sorti de la fenêtre de "
    "30 jours. Des suppressions n'apparaîtront qu'après 30 jours de fonctionnement.",
)

add_heading(doc, "6.4 Vérifier que la rétention est réellement appliquée", 2)

doc.add_paragraph(
    "Les propriétés de rétention sont posées sur chaque table de backup au moment du clone. "
    "Pour les contrôler :"
)

add_code(
    doc,
    "DESCRIBE DETAIL delta.`abfss://uc-backup@stclientdrbackup.dfs.core.windows.net/\n"
    "  backup/incremental/<catalog>/<schema>/<table>`;",
)

doc.add_paragraph("Valeurs attendues pour retain_daily = 30 :")

add_table(
    doc,
    ["Propriété", "Valeur attendue"],
    [
        ["delta.logRetentionDuration", "interval 33 days"],
        ["delta.deletedFileRetentionDuration", "interval 32 days"],
    ],
    col_widths=[7, 9],
)

add_note(
    doc,
    "Delta impose que la rétention du journal des transactions couvre au moins celle des "
    "fichiers de données, d'où le jour d'écart. Ces propriétés sont écrites lors du clone : "
    "une table ignorée parce qu'inchangée conserve les valeurs posées lors de son dernier "
    "clone effectif.",
)

doc.add_page_break()


# ── 7. Validation ─────────────────────────────────────────────────────────────

add_heading(doc, "7. Validation post-déploiement", 1)

doc.add_paragraph(
    "À exécuter après le premier backup, avant l'activation des planifications. Chaque point "
    "indique la sortie attendue dans les journaux d'exécution du job."
)

add_table(
    doc,
    ["#", "Vérification", "Où regarder", "Sortie attendue"],
    [
        ["1", "Métadonnées UC exportées", "Journal 01_uc_metadata", "Nombre de catalogs, schémas et tables cohérent avec l'audit du §3"],
        ["2", "Tables clonées sans erreur", "Journal 02_data_clone", "Aucune ligne ERREUR ; les tables ignorées le sont pour un motif explicite (vue, format non clonable)"],
        ["3", "Détection de changement active", "Journal 02_data_clone, second run", "Mention d'une version Delta inchangée sur les tables non modifiées"],
        ["4", "Reprise sur interruption", "Stockage, incremental/_checkpoints/", "Un fichier daté du jour, contenant les tables déjà traitées"],
        ["5", "Configuration du workspace", "Journal 00_orchestrator", "Nombre de jobs et de notebooks chargés dans le manifeste, sans avertissement"],
        ["6", "Rétention effectivement posée", "Requête DESCRIBE DETAIL du §6.4", "interval 33 days et interval 32 days"],
        ["7", "VACUUM exécuté", "Journal 06_retention, étape 6.5", "Le jour planifié : une ligne par table, 0 fichier supprimé est normal avant 30 jours. Les autres jours : « VACUUM ignoré »"],
        ["8", "Restauration fonctionnelle", "Notebook 07_restore en simulation", "Les commandes de restauration sont affichées, aucune n'est exécutée"],
    ],
    col_widths=[1, 4, 4.5, 6.5],
)

add_heading(doc, "7.1 À ajuster selon les résultats", 2)

doc.add_paragraph(
    "Le paramètre max_parallel vaut 8 par défaut. Cette valeur a été calibrée sur une "
    "configuration mono-nœud ; sur un cluster multi-worker, le parallélisme utile provient "
    "des exécuteurs Spark et non des threads du pilote. Si le premier run montre un pilote "
    "saturé alors que les workers sont peu chargés, réduire max_parallel à 4 et comparer."
)

doc.add_page_break()


# ── 8. Schedules ──────────────────────────────────────────────────────────────

add_heading(doc, "8. Activer les planifications", 1)

doc.add_paragraph(
    "À faire uniquement après validation du §7. Éditer databricks.yml, puis redéployer."
)

add_code(
    doc,
    "schedule:\n"
    "  quartz_cron_expression: \"0 0 1 * * ?\"\n"
    "  timezone_id: UTC\n"
    "  pause_status: UNPAUSED      # etait PAUSED",
)

add_code(doc, "databricks bundle deploy --target prod --profile prod")

add_table(
    doc,
    ["Job", "Planification par défaut", "Délai maximal"],
    [
        ["dr-backup-grants-sync", "Chaque nuit à 00:30 UTC, avant le backup", "30 minutes"],
        ["dr-backup-daily", "Chaque nuit à 01:00 UTC", "8 heures"],
        ["dr-backup-monthly", "Le 1er de chaque mois à 02:00 UTC", "24 heures"],
        ["dr-backup-coverage-report", "Le 1er de chaque mois à 06:00 UTC", "1 heure"],
    ],
    col_widths=[4.5, 7, 4.5],
)

doc.add_paragraph(
    "Le mensuel et le rapport de couverture s'appuient sur le dernier backup quotidien terminé "
    "(latest.json, mis à jour à la fin du daily), jamais sur la date du jour. Lancés après la fin du daily "
    "du 1er, ils reflètent l'état du 1er ; lancés avant, ou pendant le daily, ils reflètent le dernier "
    "jour terminé, en général la veille, et le disent dans leur sortie. En lancement manuel, l'ordre "
    "recommandé est donc : daily, attendre sa fin, puis mensuel ou rapport de couverture. Un daily qui "
    "dure plus d'une heure déborde sur l'horaire planifié du mensuel : décaler le mensuel si c'est le cas."
)

add_heading(doc, "Synchronisation automatique des droits (dr-backup-grants-sync)", 3)

doc.add_paragraph(
    "Ce job rend le backup autonome face aux nouveaux catalogs : il compare chaque jour les droits du "
    "compte de backup à ceux requis (USE CATALOG, USE SCHEMA, BROWSE, SELECT, READ VOLUME, EXECUTE sur "
    "chaque catalog standard ; READ FILES et WRITE FILES sur l'External Location ; USE CATALOG sur "
    "system). Les droits posés au niveau du catalog couvrent tous ses objets, présents et futurs : seul "
    "un nouveau catalog est à rattraper."
)
bullet(doc, "Mode report (défaut) : constat seul. En cas d'écart, le job échoue, ce qui déclenche la "
            "notification ; sa sortie liste chaque objet (OK / manquant) et les GRANT à accorder.")
bullet(doc, "Mode apply : le job accorde lui-même les droits manquants. C'est le mode à retenir en "
            "exploitation, une fois le mode report validé sur un run.")
doc.add_paragraph(
    "Les droits comparés sont les droits effectifs du compte de backup : les siens, ceux d'account users "
    "et ceux de tous les groupes dont il est membre, imbrication comprise (SP → groupe du backup → groupes "
    "de privilèges). Les groupes sont lus par l'API SCIM du compte (/api/2.0/account/scim/v2) ; le rapport "
    "de couverture (diag_03) applique la même règle. Si les groupes ne sont pas lisibles, le mode report "
    "compare les seuls droits directs (avertissement dans la sortie) et le mode apply s'interrompt, pour ne "
    "pas ré-accorder au compte de backup des droits qu'il tient déjà d'un groupe."
)
add_note(
    doc,
    "le job contrôle les droits au niveau du catalog. Si les droits du backup sont accordés schéma par "
    "schéma, par exemple via des groupes de privilèges, les catalogs restent signalés « manquant » : ce "
    "constat est fondé (un nouveau schéma ne serait pas couvert), mais le mode apply accorderait alors "
    "les droits sur tout le catalog, directement au compte de backup. Dans cette organisation, garder le "
    "mode report et accorder les droits par les groupes de privilèges.",
)
add_note(
    doc,
    "le job s'exécute avec l'identité qui déploie le bundle, qui doit être admin du metastore pour "
    "accorder les droits. Préférer un service principal d'administration à un compte nominatif, pour "
    "ne pas dépendre d'une personne.",
)

add_note(
    doc,
    "les notifications d'échec sont envoyées à l'adresse configurée dans notification_email. "
    "Il est recommandé de provoquer volontairement un échec une fois (par exemple avec un "
    "chemin de stockage erroné) pour vérifier que l'alerte arrive bien, plutôt que de le "
    "découvrir lors d'un incident réel.",
)

doc.add_page_break()


# ── 9. Restauration ───────────────────────────────────────────────────────────

add_heading(doc, "9. Restauration", 1)

doc.add_paragraph(
    "La procédure détaillée figure dans le document DR Backup — Runbook de restauration "
    "(DR_Backup_Runbook_Restauration_v4.2.docx), livré avec cette solution : paramètres de chaque "
    "notebook, scénarios de restauration partielle et totale, comportement quand un objet existe "
    "déjà. Ce chapitre en donne la vue d'ensemble."
)

add_table(
    doc,
    ["Notebook", "Restaure", "Portée"],
    [
        ["07_restore", "Tables Delta", "Une table, un schéma, un catalog, ou l'intégralité"],
        ["08_restore_workspace", "Notebooks, fichiers et dashboards, ACL, repos Git", "Sélectif par chemin"],
        ["09_restore_jobs", "Définitions de jobs", "Tous les jobs sauvegardés"],
        ["10_restore_orchestrator", "Plusieurs périmètres à la fois", "Orchestration de 07, 08, 09, 11, 12, 13 et 15"],
        ["11_restore_grants", "Permissions Unity Catalog", "Catalog, schéma, table, volume, fonction"],
        ["12_restore_uc_objects", "Volumes et fonctions Unity Catalog", "Tous, ou filtrés par catalog"],
        ["13_restore_pipelines", "Pipelines (définition, permissions)", "Tous, ou filtrés par nom ; après les notebooks"],
        ["15_restore_volume_files", "Fichiers des volumes managés", "Un volume ou tous, à une date donnée ; après 12"],
    ],
    col_widths=[4.5, 5, 6.5],
)

add_warning(
    doc,
    "tous ces notebooks démarrent en mode simulation (dry_run à true) et n'écrivent rien "
    "tant que ce paramètre n'est pas explicitement passé à false. Toujours exécuter une "
    "simulation d'abord et lire les commandes proposées.",
)

doc.add_paragraph(
    "Paramètres de périmètre de 10_restore_orchestrator : catalog_filter (permissions, volumes et "
    "fonctions), job_filter (nom de job), notebook_filter (chemin dans le workspace, pour les "
    "notebooks et leurs permissions), pipeline_filter (nom de pipeline) et volume_filter "
    "(catalogue.schéma.volume, jokers acceptés). Laissés vides, ils couvrent tout le backup : pour une "
    "restauration partielle, toujours les renseigner."
)

doc.add_paragraph(
    "07_restore ne restaure que les tables sauvegardées avec succès à la date de référence : le "
    "dernier backup, ou le dernier au plus tard à la date du point de restauration. Les tables "
    "présentes dans le stockage mais absentes de ce backup sont listées comme périmées ; "
    "include_stale = true (07_restore ou 10_restore_orchestrator) les restaure quand même, dans "
    "l'état de leur dernier backup réussi. La date d'une restauration de tables se fixe par "
    "restore_point (AAAA-MM-JJ ou horodatage), et non par backup_date."
)

doc.add_paragraph("Comportement quand l'objet existe déjà dans l'environnement cible :")

add_table(
    doc,
    ["Objet", "Notebook", "Si l'objet existe déjà"],
    [
        ['Tables Delta', '07_restore', "Écrasée (CREATE OR REPLACE … DEEP CLONE). L'historique Delta est conservé : RESTORE TABLE … VERSION AS OF revient à l'état d'avant la restauration."],
        ['Catalogues, schémas, tables, vues (DDL)', 'restore_uc.py', 'Inchangés (IF NOT EXISTS ou « already exists » ignoré).'],
        ['Volumes, fonctions', '12_restore_uc_objects', 'Inchangés ; signalés « DIFFÉRENT » si leur définition diffère du backup.'],
        ['Fichiers des volumes', '15_restore_volume_files', 'Écrasés ; les fichiers absents du backup sont conservés et listés.'],
        ['Permissions Unity Catalog', '11_restore_grants', 'Ajoutées ; les permissions accordées depuis le backup ne sont pas retirées.'],
        ['Notebooks, fichiers, tableaux de bord', '08_restore_workspace', 'Écrasés.'],
        ['Permissions du workspace', '08_restore_workspace', 'Remplacées : les permissions directes accordées depuis le backup sont retirées.'],
        ['Jobs', '09_restore_jobs', 'skip (défaut) : inchangé. replace : définition remplacée en place, même job et même historique ; permissions du backup ajoutées.'],
        ['Pipelines', '13_restore_pipelines', 'skip (défaut) : inchangé. replace : définition mise à jour en place, même pipeline et mêmes tables ; permissions du backup ajoutées.'],
    ],
    col_widths=[4, 4, 8],
)

add_warning(
    doc,
    "une restauration des tables écrase les données actuelles par celles du backup. Sur un "
    "environnement encore en service, restaurer d'abord vers un catalogue de contrôle "
    "(target_catalog) pour comparer, puis à l'emplacement d'origine.",
)

add_heading(doc, "9.1 Restauration ponctuelle sans notebook", 2)

doc.add_paragraph("Pour une table isolée, la restauration peut se faire directement en SQL :")

add_code(
    doc,
    "-- Depuis l'incremental, a une date donnee\n"
    "CREATE OR REPLACE TABLE `catalog`.`schema`.`table`\n"
    "DEEP CLONE delta.`abfss://.../backup/incremental/catalog/schema/table`\n"
    "  TIMESTAMP AS OF '2026-07-15';\n\n"
    "-- Depuis une archive mensuelle\n"
    "CREATE OR REPLACE TABLE `catalog`.`schema`.`table`\n"
    "DEEP CLONE delta.`abfss://.../backup/snapshots/monthly/2026-07/catalog/schema/table`;",
)

add_note(
    doc,
    "restaurer vers un catalog temporaire plutôt que d'écraser la table de production permet "
    "de comparer avant de basculer. Les notebooks de restauration créent automatiquement le "
    "schéma cible s'il n'existe pas.",
)

add_heading(doc, "9.2 Ordre de restauration avec l'infrastructure as code", 2)

doc.add_paragraph(
    "Le backup reconstitue l'état réel du metastore, y compris des objets que l'infrastructure "
    "as code (Terraform, bundle) sait aussi recréer. Le code reste la source de vérité : il "
    "passe en premier, le backup complète."
)

numbered(doc, "IaC : storage credentials, external locations, connexions, catalogs, volumes, fonctions, pipelines, et grants s'ils sont en code.")
numbered(doc, "Données : tables Delta (scope tables).")
numbered(doc, "Compléments : volumes et fonctions créés hors code (scope uc_objects, sans effet sur les objets déjà recréés), puis permissions (scope grants, ou scripts/restore_uc.py --only-grants).")

add_warning(
    doc,
    "ne pas inverser : un objet recréé par le backup avant l'apply Terraform n'est pas dans son "
    "state, et l'apply échoue en « already exists ». Si les grants sont gérés en Terraform de "
    "façon autoritaire (databricks_grants), ne pas rejouer ceux du backup sur ces objets.",
)

add_heading(doc, "9.3 Tables dont les données ne sont pas sauvegardées : plan de reconstruction", 2)

doc.add_paragraph(
    "Certaines tables sont recréées vides par la restauration : tables à filtre de lignes ou masque de "
    "colonnes, formats non clonables. Elles apparaissent en « Partiel » dans le rapport de couverture "
    "(§3.4) et dans la liste « Tables non sauvegardées » du rapport de chaque backup. Leur "
    "reconstruction revient à l'équipe propriétaire de la table, en relançant le traitement qui "
    "l'alimente depuis sa source ; la solution restaure la définition de la table et celle du job ou "
    "du pipeline qui l'alimente."
)

doc.add_paragraph("Retrouver le traitement qui écrit dans la table (lignage Unity Catalog) :")
add_code(doc, "SELECT DISTINCT entity_type, entity_id, created_by, max(event_time) AS derniere_ecriture\nFROM system.access.table_lineage\nWHERE target_table_full_name = '<catalog>.<schema>.<table>'\nGROUP BY ALL ORDER BY derniere_ecriture DESC;")
doc.add_paragraph(
    "entity_type et entity_id désignent le job, le pipeline ou le notebook qui écrit dans la table. "
    "L'onglet Lineage de la table dans Catalog Explorer donne la même information. Accès requis aux "
    "tables système system.access."
)

add_warning(
    doc,
    "vérifier que la source permet un rechargement complet. Un chargement incrémental, ou une source "
    "qui purge son historique, ne reconstruit qu'une partie de la table. Dans ce cas, envisager une "
    "copie par lecture (si diag_04 donne COMPLETE pour le compte de backup) ou porter le filtre par une "
    "vue plutôt que par la table, pour qu'elle redevienne clonable.",
)

doc.add_paragraph("Fiche à tenir au plan de reprise pour chacune de ces tables :")
add_table(
    doc,
    ["Rubrique", "Contenu"],
    [
        ["Table", "catalog.schema.table"],
        ["Raison", "Filtre de lignes / masque de colonnes / format non clonable"],
        ["Responsable", "Équipe propriétaire et contact nominatif"],
        ["Traitement à relancer", "Job ou pipeline, paramètres d'un chargement complet"],
        ["Source", "Système d'origine et profondeur d'historique disponible"],
        ["Données perdues", "Ce que la reconstruction ne retrouvera pas"],
        ["Durée estimée", "Temps de reconstruction"],
    ],
    col_widths=[4, 12],
)

doc.add_page_break()


# ── 10. Checklist ─────────────────────────────────────────────────────────────

add_heading(doc, "10. Checklist de déploiement", 1)

add_table(
    doc,
    ["Fait", "Étape", "Section"],
    [
        ["", "Compte de stockage et container créés", "2.2"],
        ["", "Storage Credential créé et rôle IAM attribué", "2.3"],
        ["", "External Location créée et accès vérifié", "2.4"],
        ["", "GRANT accordés sur l'External Location et les catalogs", "2.5"],
        ["", "Service Principal créé et déclaré dans Databricks", "2.6"],
        ["", "CLI Databricks installée, version 0.2xx ou supérieure", "2.7"],
        ["", "Audit exécuté, tables à optimiser identifiées", "3.1"],
        ["", "Rapport de couverture lu, objets « à traiter » pris en charge", "3.4"],
        ["", "Tables protégées contrôlées sous l'identité du backup (diag_04)", "3.5"],
        ["", "OPTIMIZE réalisé sur les tables signalées", "3.3"],
        ["", "databricks.yml adapté à l'environnement", "4.2"],
        ["", "Profil CLI configuré et connexion vérifiée", "4.3"],
        ["", "Test de connectivité de bout en bout réussi", "4.4"],
        ["", "Bundle déployé, quatre jobs visibles dans Workflows (daily, monthly, grants-sync, coverage-report)", "4.5"],
        ["", "Cluster dimensionné selon le nombre de tables", "5.1"],
        ["", "Premier backup exécuté manuellement", "5.4"],
        ["", "Les 8 points de validation sont vérifiés", "7"],
        ["", "Alerte d'échec testée volontairement", "8"],
        ["", "Restauration testée en simulation", "9"],
        ["", "dr-backup-grants-sync validé en report puis passé en apply", "8"],
        ["", "Planifications activées", "8"],
        ["", "Fiches de reconstruction rédigées pour les tables non sauvegardées", "9.3"],
    ],
    col_widths=[1.5, 11, 3.5],
)

doc.add_page_break()


# ── Annexe A — Dépannage ──────────────────────────────────────────────────────

add_heading(doc, "Annexe A — Dépannage", 1)

doc.add_paragraph(
    "Les erreurs suivantes ont toutes été rencontrées lors de déploiements réels. Elles sont "
    "documentées avec leur message exact pour permettre une recherche directe."
)

add_heading(doc, "A.1 bundle deploy échoue sur registry.terraform.io", 2)

add_code(doc, "Error: terraform init: could not connect to registry.terraform.io")

doc.add_paragraph(
    "La CLI télécharge un fournisseur Terraform lors du premier déploiement. Un proxy ou un "
    "pare-feu d'entreprise peut bloquer cet accès, y compris lorsque le même hôte répond "
    "correctement à un curl : le client Terraform n'utilise pas nécessairement la même "
    "configuration de proxy que le système."
)

doc.add_paragraph("Contournement, si le déblocage réseau n'est pas immédiat : importer les notebooks directement, sans passer par Terraform.")

add_code(
    doc,
    "databricks workspace import \\\n"
    "  /Workspace/Shared/dr-backup/.bundle/dr-backup/prod/files/notebooks/02_data_clone \\\n"
    "  --file notebooks/02_data_clone.py --language PYTHON \\\n"
    "  --format SOURCE --overwrite --profile prod",
)

add_note(
    doc,
    "sous Git Bash pour Windows, préfixer la commande par MSYS_NO_PATHCONV=1, sans quoi le "
    "chemin /Workspace/... est réécrit en chemin Windows local et l'import échoue.",
)

add_warning(
    doc,
    "ce contournement pousse le code mais ne crée pas les jobs. Il permet de corriger un "
    "notebook sur un déploiement existant ; il ne remplace pas un bundle deploy initial.",
)

doc.add_paragraph("Variante : le téléchargement de Terraform lui-même est refusé.")

add_code(doc, "Error: error downloading Terraform: unable to verify checksums signature: openpgp: key expired")

doc.add_paragraph(
    "La CLI vérifie la signature du binaire Terraform qu'elle télécharge ; une clé de signature "
    "expirée bloque le téléchargement. Installer Terraform sur le poste (ou réutiliser celui d'un "
    "déploiement précédent, sous .databricks/bundle/<cible>/bin/) et l'indiquer à la CLI :"
)

add_code(
    doc,
    "export DATABRICKS_TF_EXEC_PATH=/chemin/vers/terraform\n"
    "export DATABRICKS_TF_VERSION=<version affichée par terraform version>\n"
    "databricks bundle validate --target <cible>",
)

add_heading(doc, "A.2 Erreur 403 lors de l'utilisation d'un token personnel", 2)

add_code(doc, "Error: 403 Forbidden — insufficient scope: all-apis")

doc.add_paragraph(
    "Un token d'accès personnel créé avec une restriction de périmètre ne couvre pas "
    "l'ensemble des API nécessaires au déploiement. Recréer le token sans restriction de "
    "périmètre, ou utiliser un Service Principal (§2.6)."
)

add_heading(doc, "A.3 URL de stockage renseignée à la place de l'URL du workspace", 2)

doc.add_paragraph(
    "Erreur fréquente lors de la configuration de la CLI. Le champ host attend l'URL du "
    "workspace Databricks."
)

add_table(
    doc,
    ["Champ", "Valeur attendue"],
    [
        ["host (profil CLI)", "https://adb-<id>.<n>.azuredatabricks.net"],
        ["backup_root (databricks.yml)", "abfss://<container>@<compte>.dfs.core.windows.net/backup"],
    ],
    col_widths=[5, 11],
)

add_heading(doc, "A.4 SCHEMA_NOT_FOUND lors d'une restauration", 2)

add_code(doc, "[SCHEMA_NOT_FOUND] The schema `<catalog>`.`<schema>` cannot be found")

doc.add_paragraph(
    "Se produit lors d'une restauration vers un catalog neuf : un DEEP CLONE ne crée pas le "
    "schéma cible. Les notebooks de restauration exécutent désormais un CREATE SCHEMA IF NOT "
    "EXISTS au préalable. En cas de restauration manuelle en SQL, créer le schéma avant le "
    "clone."
)

add_heading(doc, "A.5 Échec d'écriture vers l'External Location", 2)

doc.add_paragraph("Trois causes possibles, à vérifier dans cet ordre :")

numbered(doc, "Le cluster n'est pas en mode d'accès Dédié (Single User). C'est la cause la plus fréquente : le passage d'identité vers Unity Catalog n'existe pas en mode Standard.")
numbered(doc, "Les GRANT du §2.5 n'ont pas été accordés au principal qui exécute le job.")
numbered(doc, "Le rôle IAM sur le compte de stockage n'est pas encore propagé. Attendre 10 minutes et réessayer.")

add_heading(doc, "A.6 Une table est absente du backup", 2)

doc.add_paragraph(
    "Le rapport du jour liste les tables non sauvegardées et leur cause (section « Tables non "
    "sauvegardées »). Comportement attendu dans les cas suivants :"
)

bullet(doc, "Vue, vue matérialisée ou Streaming Table : non clonable par DEEP CLONE")
bullet(doc, "Table dans un format autre que Delta")
bullet(doc, "Table protégée par un filtre de lignes ou un masque de colonnes : non clonable, "
            "listée comme non clonable dans le rapport")
bullet(doc, "Catalog auquel le principal du job n'a pas accès en lecture")
bullet(doc, "Catalog exclu par conception (hive_metastore, system, samples) ou schéma information_schema")
bullet(doc, "Catalog fédéré ou Delta Sharing : exclu par conception, signalé par une ligne [SKIP] dans 01_uc_metadata")
bullet(doc, "Table étrangère ou index AI Search (type FOREIGN) : définition liée à une connexion ou un endpoint, "
            "signalée par une ligne [SKIP] dans 01_uc_metadata ; à recréer en IaC")

doc.add_paragraph(
    "Le catalog sans accès en lecture est le seul cas réellement problématique et le seul silencieux. "
    "C'est la raison pour laquelle le point 1 de la validation du §7 consiste à recouper le nombre "
    "de tables sauvegardées avec celui relevé lors de l'audit."
)

doc.add_paragraph(
    "Pour une table en erreur, la colonne « Cause » nomme en clair les cas fréquents, avant le message "
    "Spark : « droits insuffisants du compte de backup sur la table » (SELECT, USE SCHEMA, USE CATALOG "
    "à accorder) et « table introuvable » (table supprimée pendant le backup, ou invisible au compte "
    "de backup)."
)

add_heading(doc, "A.7 Volume copié élevé pour peu de tables modifiées", 2)

doc.add_paragraph(
    "Le volume affiché par 02_data_clone et par le rapport du jour est celui réellement copié, pas la "
    "taille des tables. Une table dont la version n'a pas changé depuis la veille est sautée sans DEEP "
    "CLONE ; une table modifiée ne recopie que ses nouveaux fichiers. Delta ne modifie jamais un fichier "
    "existant : une table rechargée chaque jour (INSERT OVERWRITE, CREATE OR REPLACE, full refresh), un "
    "MERGE large ou un OPTIMIZE réécrivent une grande partie de ses fichiers, que le backup recopie."
)

doc.add_paragraph(
    "La section « Plus gros volumes copiés » du rapport du jour liste les 20 tables au plus gros volume "
    "copié, avec la part de la table recopiée. Une part proche de 100 % chaque jour désigne une table "
    "réécrite entièrement : c'est normal pour le backup, le levier éventuel est dans son alimentation "
    "(chargement incrémental plutôt que rechargement complet)."
)

add_heading(doc, "A.8 Erreur 401 à l'authentification du Service Principal", 2)

add_code(doc, "Error: 401 Unauthorized")

doc.add_paragraph(
    "Cause la plus fréquente : le secret renseigné ne correspond pas au type de champ utilisé. "
    "Un Service Principal peut détenir deux secrets de nature différente, qui ne se "
    "configurent pas avec les mêmes clés."
)

add_table(
    doc,
    ["Origine du secret", "Champs à utiliser"],
    [
        ["Généré dans Databricks (console de compte, onglet Secrets)", "client_id, client_secret"],
        ["Généré dans Microsoft Entra ID (App registration)", "azure_client_id, azure_client_secret, azure_tenant_id"],
    ],
    col_widths=[8, 8],
)

doc.add_paragraph("Autres causes, à vérifier ensuite :")

bullet(doc, "Secret expiré : un secret Entra ID a une durée de validité définie à sa création.")
bullet(doc, "Secret tronqué à la copie, ou espace résiduel en fin de ligne dans le fichier de profils.")
bullet(doc, "Fichier enregistré sous un nom incorrect. Sous Windows, le Bloc-notes ajoute une extension .txt si le nom n'est pas saisi entre guillemets.")

add_note(
    doc,
    "une erreur 401 signifie que l'identité n'a pas été reconnue. Une erreur 403 signifie "
    "l'inverse : l'identité est valide mais ne dispose pas des droits nécessaires. Distinguer "
    "les deux oriente immédiatement le diagnostic.",
)

doc.add_page_break()


# ── Annexe B — OAuth ──────────────────────────────────────────────────────────

add_heading(doc, "Annexe B — Déploiement de test avec authentification utilisateur", 1)

doc.add_paragraph(
    "La création d'un Service Principal requiert des droits d'administration sur Microsoft "
    "Entra ID, qui ne sont pas toujours disponibles immédiatement. Pour valider un "
    "environnement sans attendre, la CLI accepte une authentification utilisateur par OAuth."
)

add_code(
    doc,
    "databricks auth login \\\n"
    "  --host https://adb-1234567890123456.7.azuredatabricks.net \\\n"
    "  --profile test\n\n"
    "databricks current-user me --profile test\n"
    "databricks bundle deploy --target dev --profile test",
)

doc.add_paragraph(
    "Le navigateur s'ouvre pour l'authentification, puis le jeton est mis en cache "
    "localement. Aucun secret n'est stocké en clair."
)

add_warning(
    doc,
    "cette méthode convient à la validation d'un environnement, pas à un usage planifié. Les "
    "jobs s'exécuteraient sous une identité nominative : les sauvegardes s'interrompraient au "
    "départ de la personne ou à la révocation de son accès. Basculer sur le Service Principal "
    "(§2.6) avant activation des planifications du §8.",
)

add_heading(doc, "B.1 Cibles de déploiement", 2)

doc.add_paragraph(
    "Le bundle définit deux cibles, ce qui permet de valider sur un environnement de test "
    "sans toucher à la production. Vérifier que backup_root et workspace.host de la cible dev "
    "pointent bien vers l'environnement de test avant tout déploiement."
)

add_table(
    doc,
    ["Cible", "Usage", "Commande"],
    [
        ["dev", "Validation, tests", "databricks bundle deploy --target dev"],
        ["prod", "Production", "databricks bundle deploy --target prod"],
    ],
    col_widths=[2.5, 4.5, 9],
)

add_note(
    doc,
    "en cible dev, les jobs sont préfixés du nom de l'utilisateur et restent en pause, ce qui "
    "évite toute confusion avec les jobs de production dans la liste des Workflows.",
)


# ── Écriture ──────────────────────────────────────────────────────────────────

out_dir = os.path.dirname(os.path.abspath(__file__))
out_path = os.path.join(out_dir, "DR_Backup_Guide_Deploiement_v4.2.docx")
doc.save(out_path)
print(f"[OK] Guide genere : {out_path}")
