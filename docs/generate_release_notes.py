"""Génère DR_Backup_Notes_de_Version_v4.2.docx.

Document d'accompagnement d'une relivraison : ce qui change, ce que le client va constater,
ce qu'il doit faire. La charte est partagée avec le guide de déploiement via docs/docx_style.py.
Les notes de la v4.1 restent dans l'historique git et dans le .docx déjà livré.

Usage : python docs/generate_release_notes.py
"""

import datetime
import os

from docx_style import (
    new_document,
    add_heading,
    add_code,
    add_table,
    add_note,
    add_warning,
    bullet,
    numbered,
    add_title_page,
)

doc = new_document()

add_title_page(
    doc,
    title="DR Backup Databricks",
    subtitle="Notes de version",
    version="Version 4.2",
    date_str=datetime.date.today().strftime("%d/%m/%Y"),
)


# ── 1. Résumé ─────────────────────────────────────────────────────────────────

add_heading(doc, "1. En résumé", 1)

doc.add_paragraph(
    "Cette version élargit le périmètre sauvegardé aux volumes et fonctions Unity Catalog, à "
    "l'ensemble du workspace (tous les dossiers, notebooks et fichiers) et aux pipelines ; elle "
    "corrige la cause de l'échec quotidien du premier run du backup et ajoute un rapport qui "
    "indique, objet par objet, ce qui est restaurable et par quel moyen."
)

doc.add_paragraph(
    "Un test complet de sauvegarde puis de restauration, objet par objet, a été mené sur "
    "l'environnement de test avant cette livraison. Il a mis au jour plusieurs défauts silencieux, "
    "corrigés dans cette version (§2.8 à §2.19) ; les plus importants concernent les jobs, "
    "sauvegardés sans leurs tâches, et le workspace, dont une partie pouvait manquer au backup."
)

add_note(
    doc,
    "aucun impact sur vos données ni sur le backup existant. La mise à jour touche les "
    "notebooks, le dossier lib/ et la définition du cluster du job quotidien. Aucun re-clonage, "
    "aucune perte de fenêtre de restauration.",
)

add_table(
    doc,
    ["Document livré", "Contenu"],
    [
        ["Notes de version v4.2 (ce document)", "Changements, procédure de mise à jour, vérifications"],
        ["Guide de déploiement v4.2", "Installation, prérequis, contrôles (diag_03, diag_04), "
                                      "synchronisation des droits, plan de reconstruction"],
        ["Runbook de restauration v4.2", "Procédure de restauration détaillée, paramètres des notebooks, "
                                         "comportement quand un objet existe déjà"],
    ],
    col_widths=[5.5, 10.5],
)

add_heading(doc, "1.1 Ce que vous allez constater", 2)

add_table(
    doc,
    ["Constat", "Explication"],
    [
        ["Le backup quotidien réussit dès la première tentative",
         "Le driver du cluster passe en Standard_E8s_v3 : sa mémoire ne sature plus (§2.1)"],
        ["Deux nouveaux fichiers dans uc_metadata/ : 05_volumes.sql, 06_functions.sql",
         "Définitions des volumes et des fonctions (§3.1)"],
        ["Des lignes [SKIP] Catalog … (FOREIGN_CATALOG) dans la sortie de 01_uc_metadata",
         "Catalogs fédérés et Delta Sharing désormais exclus par conception (§2.2)"],
        ["Plus de traces Java de plusieurs centaines de lignes dans les sorties",
         "Les avertissements n'affichent plus que le message utile (§2.3)"],
        ["Un nouveau périmètre uc_objects dans l'orchestrateur de restauration",
         "Restauration des volumes et fonctions (§3.2)"],
        ["Les notebooks de tous les dossiers (/Users, dossiers projet) sont sauvegardés, avec les fichiers",
         "Export complet du workspace (§3.4) ; /Repos reste exclu, son contenu est dans Git"],
        ["Un dossier workspace/ et un dossier pipelines/ dans chaque backup daté",
         "Nouveau format d'export et sauvegarde des pipelines (§3.4, §3.5)"],
        ["L'étape workspace_config peut durer plus longtemps",
         "Elle parcourt désormais tout le workspace, avec 4 appels simultanés et des réessais (§2.9)"],
        ["Le premier backup après la mise à jour recopie toutes les tables",
         "Changement du test « table inchangée » (§2.13) ; copie incrémentale, une seule fois"],
        ["Le rapport affiche tables découvertes, sauvegardées, non clonables et en erreur",
         "Avec la liste des tables non sauvegardées et leur cause (§2.12)"],
        ["Le statut global peut passer à « degraded »",
         "Table en erreur de clone ou objets du workspace non exportés (§2.9, §2.12)"],
        ["07_restore liste des tables « périmées » et ne les restaure pas",
         "Tables absentes du backup de la date de référence (§2.15)"],
        ["Trois nouveaux filtres dans 10_restore_orchestrator",
         "notebook_filter, pipeline_filter, volume_filter (§2.16)"],
        ["Deux nouveaux jobs dans Workflows, en pause : dr-backup-grants-sync et dr-backup-coverage-report",
         "Synchronisation des droits du compte de backup (§3.6) et rapport de couverture mensuel (§3.3)"],
        ["Les metric views apparaissent dans uc_metadata/03_tables.sql (CREATE VIEW … WITH METRICS)",
         "Leur définition est désormais sauvegardée et restaurable (§2.17)"],
        ["01_uc_metadata affiche « N tables et M vues » et des lignes [SKIP] pour les tables étrangères et index AI Search",
         "Compteur détaillé ; ces objets ne sont plus en erreur d'export (§2.24, §2.27)"],
        ["Un avertissement « pas admin du workspace » dans 05_workspace_config, tant que le droit n'est pas accordé",
         "Le compte de backup doit être admin du workspace pour voir repos, jobs, pipelines et dossiers (§2.26)"],
        ["Le rapport du daily liste les plus gros volumes copiés, avec la part de la table recopiée",
         "Repère les tables réécrites entièrement chaque jour (§2.28)"],
        ["Les étapes report et retention apparaissent dans le rapport du daily, « en cours » / « à venir »",
         "Leur statut final est dans latest.json (§2.29)"],
        ["Une ligne « volume(s) technique(s) <uuid>_checkpoints exclu(s) » dans 01_uc_metadata et 14_volume_files",
         "Volumes d'état de streaming exclus du backup, « Exclu » dans le rapport de couverture (§2.32)"],
        ["Les messages « Export échoué » de 05_workspace_config indiquent la raison donnée par l'API",
         "Plus seulement « HTTP 400 » (§2.31)"],
        ["Des lignes « Non exportable (plus de 50 Mo…) » dans 05_workspace_config et dans le rapport de couverture",
         "Fichiers du workspace trop gros pour l'API d'export : signalés sans dégrader le daily (§2.34)"],
        ["Une étape coverage_inventory dans le daily et un fichier coverage_inventory.json dans meta_root, si la variable est renseignée",
         "Le rapport de couverture se produit sans accès au stockage du backup (§2.35)"],
        ["L'étape workspace_config en erreur affiche un message court dans le rapport du daily",
         "Nombre d'objets non sauvegardés par type, au lieu d'une pile Java (§2.37)"],
        ["Une cause « … sans message — origine : … » pour une table en erreur au clone",
         "Premières lignes de la pile quand Spark ne donne aucun message (§2.37)"],
        ["Des lignes « Supprimé pendant le backup, non exporté » dans 05_workspace_config",
         "Objet effacé entre son inventaire et son export : plus compté en erreur (§2.37)"],
        ["Un dossier tests/ dans la livraison",
         "Tests unitaires et simulations rejouables sur un poste, sans Databricks (§2.36)"],
        ["Le rapport de couverture passe en vert les vues, volumes, fonctions, jobs, pipelines présents dans le backup",
         "Le contenu du dernier backup prime sur le calcul des droits pour tous les objets (§2.23)"],
    ],
    col_widths=[6.5, 9.5],
)

doc.add_page_break()


# ── 2. Corrections ────────────────────────────────────────────────────────────

add_heading(doc, "2. Corrections", 1)

add_heading(doc, "2.1 Échec quotidien du premier run (mémoire du driver)", 2)

doc.add_paragraph(
    "Chaque nuit, la première tentative du job dr-backup-daily s'arrêtait avec l'erreur "
    "GC overhead limit exceeded après environ deux heures, et seule une seconde tentative "
    "terminait le backup. Les métriques montrent une mémoire Java du driver saturée (16,8 Go "
    "sur Standard_DS4_v2) peu après le début de la copie des tables."
)

doc.add_paragraph(
    "La mémoire du driver croît avec le nombre de tables traitées dans un même run, pas avec "
    "leur volume : la seconde tentative aboutissait parce qu'elle repartait d'un driver neuf avec "
    "seulement les tables restantes. Le driver passe en Standard_E8s_v3 (64 Go, environ 40 Go de "
    "mémoire Java) ; les workers restent inchangés."
)

add_table(
    doc,
    ["Élément", "Avant", "Après"],
    [
        ["Driver", "Standard_DS4_v2 (28 Go)", "Standard_E8s_v3 (64 Go)"],
        ["Workers", "4 × Standard_DS4_v2", "inchangé"],
        ["Coût du driver", "—", "quelques centimes de plus par heure"],
        ["Coût total attendu", "run en échec (~2 h de cluster complet) + seconde tentative", "un seul run"],
    ],
    col_widths=[3.5, 6, 6.5],
)

doc.add_paragraph(
    "La cause a été identifiée et corrigée dans le notebook de copie : chaque table traitée "
    "laissait dans la session un état Delta mis en cache, jamais libéré. Ce cache est désormais "
    "vidé toutes les 50 tables, sans effet sur le résultat de la copie. Mesure sur 200 tables :"
)

add_table(
    doc,
    ["200 tables traitées", "Avant", "Après"],
    [
        ["États Delta restés en cache", "200 (un par table)", "0"],
        ["Mémoire du driver", "en hausse continue (+620 Mo)", "stable (~500 Mo)"],
    ],
    col_widths=[6, 5, 5],
)

add_note(
    doc,
    "le driver Standard_E8s_v3 reste recommandé comme marge de sécurité : la correction supprime "
    "la croissance, la mémoire supplémentaire absorbe les pics.",
)

add_heading(doc, "2.2 Catalogs fédérés et Delta Sharing", 2)

doc.add_paragraph(
    "Les catalogs Lakehouse Federation (par exemple vers SQL Server) étaient traités comme des "
    "catalogs standards : le backup exportait un CREATE CATALOG simple qui, rejoué, aurait créé "
    "un catalog vide à la place du catalog fédéré, et interrogeait la base source à chaque "
    "exécution (erreur FAILED_JDBC si la connexion est cassée). Ces catalogs, ainsi que ceux de "
    "Delta Sharing, sont désormais exclus : leurs données ne sont pas dans Databricks et leur "
    "définition (connexion, partage) relève de l'infrastructure as code."
)

add_heading(doc, "2.3 Sorties de notebooks tronquées", 2)

doc.add_paragraph(
    "Un catalog inaccessible faisait afficher l'exception complète, avec une trace Java de "
    "plusieurs centaines de lignes. La sortie dépassait la limite de l'interface et la synthèse "
    "finale était perdue. Les avertissements n'affichent plus que le message, par exemple :"
)

add_code(doc, "[WARN] Volumes de db_demo non listables : [INSUFFICIENT_PERMISSIONS] "
              "User does not have USE CATALOG on Catalog 'db_demo'.")

add_heading(doc, "2.4 Permissions héritées exportées comme permissions directes", 2)

doc.add_paragraph(
    "La commande SHOW GRANTS sur un objet renvoie aussi les droits hérités de son catalog et "
    "de son schéma. L'export les réécrivait tous comme des droits posés sur l'objet lui-même : "
    "une restauration les aurait matérialisés en droits explicites, objet par objet. Un droit "
    "retiré plus tard au niveau du catalog serait alors resté actif sur chaque table. Seuls les "
    "droits posés sur l'objet lui-même sont désormais exportés ; sur l'environnement de test, "
    "le fichier des permissions est passé de 308 à 150 lignes."
)

add_warning(
    doc,
    "les fichiers 04_grants.sql produits par les versions précédentes contiennent ces droits "
    "hérités. Pour une restauration des permissions, utiliser de préférence un backup réalisé "
    "avec la version 4.2.",
)

add_heading(doc, "2.5 Robustesse de la copie des tables", 2)

bullet(doc, "Le point de reprise est écrit toutes les 50 tables ou toutes les 2 minutes, au lieu de "
            "toutes les 5 tables : environ 900 écritures de moins par run. Après une interruption, au "
            "plus 50 tables sont recopiées, sans conséquence (la copie est idempotente).")
bullet(doc, "Un accès concurrent entre threads au suivi de progression pouvait interrompre le run "
            "(« dictionary changed size during iteration ») ; il est protégé.")
bullet(doc, "Les messages d'erreur stockés dans le suivi et le manifest sont bornés, sans trace Java.")

add_heading(doc, "2.6 Fonctions Python", 2)

doc.add_paragraph(
    "Le corps d'une fonction Python gagnait une ligne vide au début et à la fin à chaque cycle "
    "de sauvegarde et de restauration. Il est désormais restauré à l'identique."
)

add_heading(doc, "2.7 Emplacement du dossier lib/", 2)

doc.add_paragraph(
    "Les jobs cherchaient les modules partagés dans un chemin fixe, la variable lib_path de "
    "databricks.yml, alors que databricks bundle deploy dépose lib/ dans le dossier du bundle. "
    "Si ce chemin pointait vers une copie ancienne ou absente, la sauvegarde des volumes et "
    "fonctions était sautée (simple avertissement) et les restaurations qui utilisent lib/ "
    "échouaient. Les jobs utilisent désormais le lib/ déployé par le bundle, toujours à jour "
    "avec les notebooks, et un notebook lancé à la main trouve le lib/ situé à côté de lui. "
    "La variable lib_path disparaît."
)

add_heading(doc, "2.8 Jobs sauvegardés sans leurs tâches", 2)

doc.add_paragraph(
    "La liste des jobs était demandée à l'API avec un paramètre que celle-ci ignorait : chaque job "
    "était sauvegardé avec son nom, son planning et ses permissions, mais sans ses tâches. Une "
    "restauration recréait des jobs vides. Les définitions sont désormais complètes, y compris pour "
    "les jobs de plus de 100 tâches."
)

add_warning(
    doc,
    "les backups réalisés avec les versions précédentes ne contiennent pas les tâches des jobs. "
    "Ne pas s'appuyer sur eux pour restaurer des jobs : attendre un backup réalisé avec la "
    "version 4.2.",
)

add_heading(doc, "2.9 Objets du workspace perdus en cas de limitation de débit", 2)

doc.add_paragraph(
    "L'export du workspace envoyait jusqu'à 16 requêtes simultanées. Au-delà d'un certain débit, "
    "l'API répond « Too many requests » (HTTP 429) : les objets concernés n'étaient pas sauvegardés "
    "et l'étape se terminait quand même en succès. Sur l'environnement de test, le dossier /Shared "
    "entier manquait au backup. Chaque appel est désormais rejoué après un délai en cas de refus, le "
    "parallélisme par défaut passe à 4, et l'étape workspace_config échoue (statut global « degraded ») "
    "si des objets restent non exportés."
)

add_heading(doc, "2.10 Permissions du workspace et des repos jamais restaurées", 2)

doc.add_paragraph(
    "08_restore_workspace renvoyait les permissions sous la forme où l'API les lit, pas sous celle "
    "où elle les écrit : chaque restauration de permissions de dossier, notebook ou repo Git était "
    "refusée (« Permission type not defined »). Elles sont désormais converties, comme pour les jobs "
    "et les pipelines."
)

add_heading(doc, "2.11 Vues et catalogues recréés au mauvais endroit", 2)

bullet(doc, "Les définitions de vues étaient exportées sous la forme schéma.vue, sans le catalogue : "
            "rejouées, elles créaient la vue dans le catalogue courant. Elles sont désormais "
            "qualifiées catalogue.schéma.vue.")
bullet(doc, "Les catalogues étaient exportés sans leur emplacement de stockage géré : sur un "
            "metastore sans stockage racine, leur recréation échouait. L'emplacement et le "
            "commentaire de chaque catalogue sont désormais repris.")

add_heading(doc, "2.12 Tables non sauvegardées invisibles", 2)

doc.add_paragraph(
    "Le rapport affichait le nombre de tables découvertes, pas celui des tables sauvegardées. Les "
    "tables que DEEP CLONE ne sait pas copier (format autre que Delta, table protégée par un filtre "
    "de lignes ou un masque de colonnes) étaient classées « vue ou format non cloneable », sans "
    "message : leurs données manquaient au backup sans que rien ne le signale."
)
bullet(doc, "Le rapport détaille les tables découvertes, sauvegardées, non clonables et en erreur, "
            "et liste les tables non sauvegardées avec leur cause.")
bullet(doc, "Une table en erreur de clone fait passer le statut global du run à « degraded ».")
bullet(doc, "Si le type des tables d'un schéma ne peut pas être lu dans information_schema, il est "
            "lu via l'API Unity Catalog : les vues ne sont plus envoyées au clone. Cause constatée : "
            "le compte du job n'avait pas USE CATALOG sur le catalog system, prérequis désormais "
            "documenté et vérifié par dr-backup-grants-sync.")

add_note(
    doc,
    "les tables protégées par un filtre de lignes ou un masque de colonnes ne peuvent pas être "
    "sauvegardées par DEEP CLONE. Elles apparaissent désormais dans le rapport ; leur couverture "
    "(reconstruction depuis la source, par exemple) est à décider table par table.",
)

add_heading(doc, "2.13 Table recréée non recopiée", 2)

doc.add_paragraph(
    "Une table inchangée depuis la veille n'est pas recopiée : le test portait sur son seul numéro "
    "de version. Une table supprimée puis recréée repart à la version 0 ; au même numéro qu'au "
    "dernier backup, elle n'était pas recopiée et le backup gardait les données de l'ancienne table. "
    "Le test porte désormais sur la version et sur la date de son enregistrement."
)

add_heading(doc, "2.14 Table en échec chaque jour après une modification de colonnes", 2)

doc.add_paragraph(
    "Quand une table source passe au nommage de colonnes par nom (column mapping) puis qu'une colonne "
    "est renommée ou supprimée, la copie existante n'accepte plus de mise à jour : la table échouait "
    "tous les jours (DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE). L'ancienne copie est désormais "
    "archivée sous incremental/_reclone_archive/<date>/ et la table est recopiée en entier."
)

add_note(
    doc,
    "le dossier _reclone_archive n'est pas purgé par la rétention : il conserve l'historique des "
    "copies remplacées, à supprimer manuellement quand il n'est plus utile.",
)

add_heading(doc, "2.15 Restauration de tables périmées", 2)

doc.add_paragraph(
    "07_restore restaurait toutes les tables présentes dans incremental/, y compris celles copiées un "
    "jour puis en erreur, non clonables ou supprimées depuis : leurs données dataient d'un backup "
    "antérieur, sans avertissement. Seules les tables sauvegardées avec succès à la date de référence "
    "(dernier backup, ou dernier backup au plus tard à la date du point de restauration) sont "
    "désormais restaurées. Les autres sont listées ; le paramètre include_stale = true les inclut."
)

add_heading(doc, "2.16 Restauration trop large depuis l'orchestrateur", 2)

doc.add_paragraph(
    "10_restore_orchestrator ne transmettait aucun filtre aux restaurations du workspace, des "
    "pipelines et des fichiers de volumes : une restauration réelle reprenait les notebooks et "
    "permissions de tous les utilisateurs, tous les pipelines et tous les volumes. Trois paramètres "
    "s'ajoutent : notebook_filter (chemin), pipeline_filter (nom) et volume_filter "
    "(catalogue.schéma.volume, jokers acceptés)."
)

add_heading(doc, "2.17 Metric views absentes du backup", 2)

doc.add_paragraph(
    "Sur le runtime des jobs, SHOW CREATE TABLE refuse les metric views "
    "(UNSUPPORTED_SHOW_CREATE_TABLE.ON_METRIC_VIEW) : leur définition n'était pas exportée et une "
    "restauration ne les recréait pas. Elle est désormais reconstruite depuis leur définition YAML "
    "(CREATE VIEW … WITH METRICS), commentaire compris, et exportée avec les autres vues dans "
    "03_tables.sql. Vérifié par une recréation depuis le backup : même type, mêmes résultats."
)

add_heading(doc, "2.18 Option « recreate » des jobs et des pipelines", 2)

bullet(doc, "Jobs : recreate laissait le job existant en place et en créait un second du même nom ; "
            "planifiés, les deux s'exécutaient. replace remplace désormais la définition du job existant "
            "(même job, même historique d'exécutions).")
bullet(doc, "Pipelines : recreate supprimait le pipeline existant avant de le recréer — et avec lui les "
            "tables qu'il gère (vues matérialisées, streaming tables). replace met désormais à jour sa "
            "définition en place, sans rien supprimer.")
doc.add_paragraph("Le paramètre conflict_mode vaut skip (défaut) ou replace ; recreate reste accepté comme "
                  "ancien nom de replace.")

add_heading(doc, "2.19 Volumes et fonctions modifiés depuis le backup", 2)

doc.add_paragraph(
    "12_restore_uc_objects ne recrée que les objets absents (IF NOT EXISTS). Un volume ou une fonction "
    "modifié depuis le backup restait tel quel sans signal ; il est désormais comparé au backup et signalé "
    "« DIFFÉRENT », en simulation comme en exécution. Il n'est pas modifié : à corriger manuellement si la "
    "version du backup doit prévaloir."
)

add_heading(doc, "2.20 Droits hérités des groupes ignorés", 2)

doc.add_paragraph(
    "Le rapport de couverture et dr-backup-grants-sync ne voyaient que les droits accordés directement au "
    "compte de backup (et à account users). Quand ces droits passent par des groupes (SP → groupe du "
    "backup → groupes de privilèges), le rapport classait à tort les objets « inaccessibles » et le job de "
    "synchronisation les signalait manquants — en mode apply, il les aurait ré-accordés directement au "
    "compte de backup, en contournant les groupes de privilèges. Les deux lisent désormais tous les groupes "
    "du compte de backup, imbrication comprise, par l'API SCIM du compte ; un objet dont l'un de ces groupes "
    "est propriétaire est accessible. Le rapport liste ces groupes dans son en-tête."
)

add_heading(doc, "2.21 Rapport de couverture : le dernier backup réel prime sur les droits", 2)

doc.add_paragraph(
    "Le rapport de couverture lisait le manifest du dernier backup, mais le verdict d'une table était "
    "d'abord décidé par le calcul des droits du compte de backup. Ce calcul reste théorique (il ne voit pas "
    "un droit hérité d'un MANAGE ou d'un propriétaire parent) : une table copiée avec succès la veille pouvait "
    "ressortir « inaccessible ». Pour les tables, le manifest fait désormais foi : copiée avec succès → "
    "sauvegardée ; en erreur → échec ; absente du manifest mais créée après ce backup → nouveau verdict "
    "« Nouvelle table », rien à traiter ; absente sans autre explication → « Couvert mais inaccessible » si "
    "les droits l'expliquent, sinon nouveau verdict « Absente du dernier backup ». Les vues, volumes, fonctions, "
    "schémas et catalogs ne figurent pas dans le manifest : pour eux, seul le calcul des droits est disponible, "
    "le rapport le rappelle. L'en-tête indique la date, le statut et l'heure d'écriture du backup de référence ; "
    "un avertissement signale un backup de plus de 2 jours. Lancer le rapport après la fin du daily."
)

add_heading(doc, "2.22 Snapshot mensuel lancé avant la fin du daily", 2)

doc.add_paragraph(
    "Le job dr-backup-monthly cherchait le manifest à la date du jour. Ce fichier n'est écrit qu'à la fin "
    "du daily du même jour : lancé avant, ou pendant le daily du 1er (cas client : daily à 01:00, mensuel à "
    "02:00, daily de plus d'une heure), le mensuel ne le trouvait pas (« Manifest non disponible ») et "
    "parcourait tout incremental/. Il copiait alors aussi des tables supprimées de la source ou en erreur "
    "au dernier daily, et, si le daily tournait en même temps, un mélange de tables à l'état de la veille "
    "et du jour. Le mensuel s'appuie désormais sur latest.json, c'est-à-dire sur le dernier backup "
    "quotidien terminé, et copie les tables marquées « success » dans son manifest ; sa sortie indique la "
    "date de référence (« backup du 2026-08-31, dernier terminé »). Le parcours de incremental/ ne reste "
    "qu'en dernier recours, si latest.json lui-même est illisible. Un snapshot mensuel antérieur à cette "
    "correction et produit avec le message « Manifest non disponible » peut contenir des tables en trop ; "
    "il reste restaurable table par table."
)

add_heading(doc, "2.23 Rapport de couverture : le contenu du backup prime pour tous les objets", 2)

doc.add_paragraph(
    "Depuis le §2.21, le résultat du clone primait sur le calcul des droits pour les tables seulement ; vues, "
    "volumes, fonctions, schémas, catalogs, jobs et pipelines restaient jugés sur ce calcul, souvent en écart "
    "avec la réalité. Le rapport lit désormais tous les fichiers du dernier backup : uc_metadata/*.sql, "
    "jobs/jobs_all.json, pipelines/pipelines_all.json, workspace/manifest.json. Un objet présent est sauvegardé ; "
    "absent, il est « Absent du dernier backup » (ou « Couvert mais inaccessible » si les droits l'expliquent, ou "
    "« Nouveau » s'il est postérieur au backup). Un job, pipeline ou dossier utilisateur absent signale en "
    "général un compte de backup qui n'est pas admin du workspace (§2.26). Les libellés « Nouvelle table » et "
    "« Absente du dernier backup » deviennent « Nouveau » et « Absent du dernier backup »."
)

add_heading(doc, "2.24 Tables étrangères et index AI Search", 2)

doc.add_paragraph(
    "SHOW CREATE TABLE ne sait pas décrire une table étrangère ni un index AI / Vector Search (type FOREIGN) : "
    "01_uc_metadata affichait « Impossible d'exporter … DATA_SOURCE_NOT_FOUND ». Ces objets sont désormais "
    "sautés avec un [SKIP] explicite et listés dans le résultat de l'étape (ddl_skipped). Leur définition dépend "
    "d'une connexion ou d'un endpoint : elle relève de l'IaC. Le rapport de couverture les classe « Non couvert », "
    "ou « As code » s'ils sont déclarés dans iac_file."
)

add_heading(doc, "2.25 Cause d'échec du clone vide ou illisible", 2)

doc.add_paragraph(
    "Une table en erreur pouvait apparaître dans le rapport du daily avec une cause vide (exception sans "
    "message). Le message n'est plus jamais vide (nom de l'exception à défaut), et deux causes fréquentes sont "
    "nommées en clair à côté du message Spark : « droits insuffisants du compte de backup sur la table » "
    "(INSUFFICIENT_PERMISSIONS, PERMISSION_DENIED) et « table introuvable » (TABLE_OR_VIEW_NOT_FOUND : table "
    "supprimée pendant le backup, ou invisible au compte de backup)."
)

add_heading(doc, "2.26 Export du workspace partiel en silence", 2)

doc.add_paragraph(
    "Les API des repos, jobs et pipelines ne renvoient que les objets visibles par le compte, sans erreur : en "
    "datalab, aucun repo ni pipeline n'était exporté, sans message. 05_workspace_config vérifie désormais au "
    "démarrage que le compte est admin du workspace et l'indique ; s'il ne l'est pas, un avertissement explicite "
    "accompagne chaque liste vide (repos, jobs, pipelines). Le compte de backup doit être admin du workspace "
    "(guide de déploiement §2.6). La liste des repos suit aussi sa pagination (seule la première page était "
    "sauvegardée). Les dossiers techniques .db_internal et .ide, créés par Databricks dans chaque dossier "
    "utilisateur, sont exclus (nouveau paramètre exclude_names) : sans valeur de restauration, ils provoquaient "
    "des PERMISSION_DENIED."
)

add_heading(doc, "2.27 Libellés tables et vues", 2)

doc.add_paragraph(
    "01_uc_metadata affichait « 7716 tables exportées » en comptant les vues ; le rapport de couverture parlait de "
    "« Table / vue ». La sortie de 01 distingue maintenant les tables (données clonées par 02) et les vues "
    "(définition seule), et la synthèse du rapport sépare tables, vues, metric views, vues matérialisées et tables "
    "étrangères. Les vues ne sont pas ignorées : leur définition est sauvegardée dans 03_tables.sql ; seul le "
    "clone, qui copie des données, ne les concerne pas."
)

add_heading(doc, "2.28 Volume copié par le daily", 2)

doc.add_paragraph(
    "Le volume affiché par 02_data_clone est celui réellement copié (copied_files_size), pas la taille des "
    "tables. Un clone incrémental recopie tous les fichiers nouveaux de la source : une table réécrite chaque "
    "jour (INSERT OVERWRITE, MERGE large, OPTIMIZE) est recopiée presque entière, d'où un volume élevé pour peu "
    "de tables. Le manifest du clone garde désormais la taille totale de chaque table (table_size_gb) et le "
    "rapport du daily liste les 20 plus gros volumes copiés avec la part de la table recopiée. Rappel : le premier "
    "daily après la mise à jour v4.2 recopie toutes les tables une fois (§2.13)."
)

doc.add_paragraph(
    "Vérifié sur l'environnement de test : une table rechargée par INSERT OVERWRITE est recopiée à 100 % ; "
    "100 lignes ajoutées à une table de même taille ne recopient que quelques petits fichiers (≈ 0 GB) ; les "
    "tables inchangées sont sautées sans DEEP CLONE."
)

add_heading(doc, "2.29 Tableau des étapes du rapport du daily", 2)

doc.add_paragraph(
    "Le rapport est généré pendant sa propre étape, avant la rétention : son tableau des étapes s'arrêtait à "
    "« diff », comme si le rapport et la rétention n'avaient pas tourné. Ces deux étapes y figurent désormais, "
    "marquées « en cours » et « à venir » ; leur statut final est dans latest.json, écrit à la fin du daily."
)

add_heading(doc, "2.30 Rapport de couverture : tables protégées hors périmètre", 2)

doc.add_paragraph(
    "Le point d'attention « N table(s) protégée(s) par un filtre de lignes ou un masque de colonnes » comptait "
    "aussi les tables du catalog system, qui porte ses propres masques (system.access.audit, "
    "system.query.history) : il signalait des tables non sauvegardées alors que toutes les tables du périmètre "
    "l'étaient. Il ne compte plus que les tables des catalogs du périmètre, comme le reste du rapport."
)

add_heading(doc, "2.31 Export du workspace interrompu par un lot trop volumineux", 2)

doc.add_paragraph(
    "05_workspace_config écrivait le contenu des objets du workspace par lots de 500, quelle que soit leur "
    "taille. En datalab (61 337 objets), un lot pesait 645 Mo, au-delà du plafond d'une tâche Spark "
    "(spark.rpc.message.maxSize, 256 Mo) : l'écriture échouait et arrêtait le notebook. Les jobs et les "
    "pipelines, exportés ensuite, manquaient aussi au backup ; l'orchestrateur signalait alors "
    "« Impossible de charger jobs.json ». Les écritures sont désormais limitées à 64 Mo ; un échec "
    "d'écriture ne compte en erreur que les objets concernés, et l'export des jobs et des pipelines a "
    "toujours lieu. Un export refusé par l'API affiche désormais son code et son message, et non plus "
    "le seul statut HTTP : par exemple « File size … exceeded max size (52428800 bytes) » pour un fichier "
    "de plus de 50 Mo, que l'API d'export du workspace refuse."
)

add_heading(doc, "2.32 Volumes techniques <uuid>_checkpoints exclus", 2)

doc.add_paragraph(
    "Des volumes nommés <uuid>_checkpoints (état de streaming d'un traitement) provoquaient un "
    "PERMISSION_DENIED à l'export de leurs droits. Sans valeur de restauration (un flux redémarré "
    "reconstruit son état), ils sont exclus du backup : ni définition, ni droits (01_uc_metadata), ni "
    "fichiers (14_volume_files). Le rapport de couverture les classe « Exclu »."
)

add_heading(doc, "2.33 Rapport de couverture : dossiers techniques comptés à tort", 2)

doc.add_paragraph(
    "Depuis le §2.26, 05_workspace_config n'exporte plus les dossiers techniques .db_internal et .ide, mais "
    "le rapport de couverture comptait encore leur contenu (par exemple les notebooks temporaires des jobs, "
    "sous .db_internal/__databricks_jobs_tmp). Un dossier utilisateur ou de service principal qui ne contenait "
    "qu'eux ressortait « Absent du dernier backup ». Le rapport ne les compte plus, comme le backup."
)

add_heading(doc, "2.34 Fichiers du workspace de plus de 50 Mo", 2)

doc.add_paragraph(
    "L'API d'export du workspace refuse tout objet de plus de 50 Mo (HTTP 400 « exceeded max size »). "
    "Compté en erreur, un tel fichier faisait échouer 05_workspace_config et passer le daily en « degraded » "
    "chaque nuit tant qu'il existait. C'est une limite de la plateforme, pas une panne : le fichier est "
    "désormais signalé « non exportable » dans la sortie de 05, listé dans workspace/manifest.json "
    "(not_exportable) et dans les points d'attention du rapport de couverture, sans faire échouer le "
    "backup. Il n'est pas sauvegardé : le déplacer vers un volume (sauvegardé par 14_volume_files) ou "
    "le reconstituer depuis sa source."
)

add_heading(doc, "2.35 Rapport de couverture sans accès au stockage du backup", 2)

doc.add_paragraph(
    "Le rapport de couverture compare ce qui existe dans la plateforme à ce que le dernier backup contient "
    "réellement. Il devait donc voir tout le catalogue et lire les fichiers du backup, ce que des règles de "
    "gouvernance peuvent interdire à un même compte. Sans accès aux fichiers du backup, il retombait sur le "
    "seul calcul des droits, qui ne dit pas si un objet a vraiment été sauvegardé."
)
doc.add_paragraph(
    "Nouvelle variable meta_root (facultative) : un emplacement distinct de backup_root. À la fin de chaque "
    "daily, 00_orchestrator y écrit un fichier unique, coverage_inventory.json : date et statut du backup, "
    "statut de chaque table au clone, noms des catalogs, schémas, tables, vues, volumes et fonctions dont la "
    "définition est exportée, identifiants des jobs et pipelines exportés, chemins des objets du workspace "
    "exportés et fichiers non exportables. L'inventaire ne contient ni données ni définitions (DDL)."
)
doc.add_paragraph(
    "Quand meta_root est renseigné, diag_03_backup_coverage lit uniquement cet inventaire : le compte qui "
    "produit le rapport a besoin du catalogue et de la lecture de meta_root, plus de backup_root. Les verdicts "
    "sont les mêmes qu'avec la lecture directe du backup. L'écriture de l'inventaire est une étape du daily "
    "(coverage_inventory) : son échec passe le run en « degraded ». Un fichier du backup que l'orchestrateur "
    "n'a pas pu lire est noté dans l'inventaire et signalé par le rapport. Si l'inventaire est illisible ou "
    "d'un format inconnu, le rapport le signale et s'en tient au calcul des droits. meta_root vide : rien ne "
    "change, le rapport lit backup_root comme avant."
)

add_heading(doc, "2.36 Tests livrés", 2)

doc.add_paragraph(
    "La livraison contient désormais le dossier tests/ (tests unitaires des règles et simulations de bout en "
    "bout de 01_uc_metadata, 05_workspace_config et diag_03_backup_coverage), avec requirements-dev.txt et "
    "pyproject.toml. Ils se rejouent sur un poste, sans Databricks : voir le guide de déploiement, §4.1."
)

add_heading(doc, "2.37 Export du workspace et clone : retours du daily du 25.11", 2)

doc.add_paragraph(
    "Le daily du 25.11 en datalab a exporté 74 420 objets du workspace et s'est terminé « degraded » pour "
    "76 objets comptés en erreur. Aucun n'était une panne du backup ; chaque cas est désormais traité."
)
add_table(
    doc,
    ["Constat", "Cause", "Correction"],
    [
        ["Notebook refusé : « exceeded the memory limit … 10563074 > 10485760 bytes »",
         "L'API d'export refuse un notebook de plus de 10 Mo, sorties de cellules comprises (cas : conversation "
         "de l'assistant sous .conversations)",
         "Signalé « non exportable », comme un fichier de plus de 50 Mo (§2.34) : sortie de 05, manifest, "
         "rapport de couverture. Non sauvegardé : vider les sorties du notebook"],
        ["Fichier refusé : HTTP 404 RESOURCE_DOES_NOT_EXIST",
         "Objet supprimé entre l'inventaire du workspace et son export (l'export dure plus de deux heures)",
         "Ligne [INFO] « Supprimé pendant le backup », compteur objects_gone : ce n'est plus une erreur"],
        ["Notebook refusé : « The Jupyter file may not be a valid notebook »",
         "L'export au format d'origine (Jupyter) échoue pour ce notebook",
         "Second essai au format SOURCE : le code du notebook est sauvegardé et restaurable"],
        ["67 jobs : « The request URI is invalid » à l'écriture du fichier du job",
         "Nom de fichier construit avec le nom complet du job, trop long pour le stockage",
         "Nom borné à 80 caractères après l'identifiant. jobs_all.json, utilisé par la restauration, "
         "contenait déjà tous les jobs"],
        ["Rapport du daily : une pile Java dans la colonne Erreur de workspace_config",
         "L'erreur de 05 n'était pas transmise à l'orchestrateur, qui n'affichait que « Workload failed »",
         "05 rend son résumé avec le message d'erreur ; l'orchestrateur l'affiche, sans pile Java"],
        ["Clone : « IllegalArgumentException sans message » sur deux tables",
         "Spark lève une exception sans texte",
         "Le message est complété par les premières lignes de la pile (« origine : … »), qui situent l'erreur. "
         "La cause elle-même reste à lire au prochain run"],
    ],
    col_widths=[5, 5, 6],
)

doc.add_page_break()



# ── 3. Ajouts ─────────────────────────────────────────────────────────────────

add_heading(doc, "3. Ajouts", 1)

add_heading(doc, "3.1 Volumes et fonctions Unity Catalog", 2)

add_table(
    doc,
    ["Objet", "Sauvegardé", "Restauré par"],
    [
        ["Volumes (managés et externes)", "Définition + permissions", "12_restore_uc_objects (scope uc_objects)"],
        ["Fichiers des volumes managés", "Copie incrémentale + index quotidien", "15_restore_volume_files (scope volume_files)"],
        ["Fonctions SQL, Python, fonctions table", "DDL complet + permissions", "12_restore_uc_objects (scope uc_objects)"],
    ],
    col_widths=[5, 5, 6],
)

doc.add_paragraph(
    "Le contenu des volumes managés est sauvegardé par la nouvelle étape 14_volume_files : seuls "
    "les fichiers nouveaux ou modifiés sont copiés chaque jour, et un index conserve l'état complet "
    "de chaque volume jour par jour. 15_restore_volume_files (scope volume_files) restaure un "
    "volume dans l'état d'une date donnée, sur la rétention quotidienne, plus un état par mois."
)

add_warning(
    doc,
    "les fichiers des volumes externes ne sont pas copiés : ils restent sur leur compte de "
    "stockage, dont la protection (soft delete, versioning, réplication) relève de sa "
    "configuration Azure.",
)

add_heading(doc, "3.2 Restauration", 2)

bullet(doc, "Nouveau scope uc_objects dans 10_restore_orchestrator, exécuté entre les tables et les permissions.")
bullet(doc, "11_restore_grants restaure aussi les permissions des volumes et des fonctions.")
bullet(doc, "scripts/restore_uc.py rejoue les fichiers dans le bon ordre (permissions en dernier), "
            "retente une fois les vues et fonctions dépendantes, et accepte --only-grants.")

add_heading(doc, "3.3 Diagnostic", 2)

bullet(doc, "diag_01_audit mesure le contenu des volumes managés (fichiers, taille, changements sur "
            "24 h) et liste les catalogs inaccessibles à l'identité qui l'exécute.")
bullet(doc, "Nouveau diag_03_backup_coverage : rapport HTML + Excel de tous les objets du metastore "
            "et du workspace, avec pour chacun le moyen de restauration (backup, as code, autre) "
            "ou son absence, les droits du compte de backup et le résultat du dernier backup.")
bullet(doc, "Nouveau job dr-backup-coverage-report (en pause, le 1er du mois à 06:00 UTC) : produit "
            "chaque mois le rapport de couverture diag_03 dans un dossier partagé "
            "(variable coverage_output_dir), avec l'identité admin qui déploie le bundle.")
bullet(doc, "Nouveau diag_04_protected_tables : pour chaque table à filtre de lignes ou masque de "
            "colonnes, indique si le compte qui l'exécute voit toutes les lignes et les valeurs réelles "
            "(COMPLETE, LIGNES_FILTREES, VALEURS_MASQUEES). À lancer sous l'identité du job de backup : "
            "c'est la condition pour qu'une copie par lecture de ces tables soit complète.")

add_note(
    doc,
    "is_account_group_member() teste un groupe du compte Databricks, pas un groupe local au "
    "workspace : un compte membre du groupe « admins » du workspace n'est pas exempté par "
    "is_account_group_member('admins'). Vérifié sur l'environnement de test.",
)

add_heading(doc, "3.4 Export complet du workspace", 2)

doc.add_paragraph(
    "Seuls les notebooks de /Shared, sur quatre niveaux de dossiers, étaient sauvegardés. Le "
    "workspace entier l'est désormais, sans limite de profondeur : notebooks dans leur format "
    "de stockage (source, ou .ipynb si le workspace stocke les notebooks en Jupyter), fichiers (.sh, .yml, .whl…) et dashboards. "
    "Le contenu est écrit par lots dans workspace/objects/, accompagné d'un inventaire "
    "(workspace/manifest.json). La restauration recrée chaque objet avec son type d'origine."
)

add_table(
    doc,
    ["Paramètre (05_workspace_config)", "Défaut", "Rôle"],
    [
        ["workspace_paths", "/", "Dossiers exportés"],
        ["exclude_paths", "/Repos", "Dossiers exclus ; le contenu des repos Git est dans Git"],
        ["export_pipelines", "true", "Sauvegarde des pipelines"],
        ["max_parallel", "4", "Appels API simultanés (au-delà, l'API limite le débit, voir §2.9)"],
    ],
    col_widths=[5, 2.5, 8.5],
)

add_warning(
    doc,
    "pour lire les dossiers personnels (/Users), l'identité du job doit être administrateur du "
    "workspace. Les dossiers qu'elle ne peut pas lire sont listés dans la sortie de l'étape "
    "workspace_config et ne sont pas sauvegardés.",
)

add_heading(doc, "3.5 Pipelines", 2)

doc.add_paragraph(
    "La définition complète de chaque pipeline et ses permissions sont sauvegardées dans "
    "pipelines/pipelines_all.json. Le nouveau notebook 13_restore_pipelines (scope pipelines de "
    "l'orchestrateur, exécuté après les notebooks) les recrée ; les pipelines déployés par un "
    "bundle sont ignorés par défaut et se redéploient avec le bundle."
)

add_note(
    doc,
    "les tables produites par un pipeline (vues matérialisées, streaming tables) ne sont pas "
    "copiées : elles sont recalculées par le pipeline, dont les sources doivent avoir conservé "
    "assez d'historique. Un pipeline continu démarre dès sa recréation.",
)

add_heading(doc, "3.6 Synchronisation des droits du compte de backup", 2)

doc.add_paragraph(
    "Le nouveau job dr-backup-grants-sync (en pause par défaut, à 00:30 UTC) compare chaque jour "
    "les droits du compte de backup à ceux requis, catalog par catalog, et sur l'External "
    "Location du backup. Les droits accordés sur un catalog couvrant tout son contenu futur, il "
    "rattrape surtout les nouveaux catalogs. En mode report (défaut), il échoue et notifie en cas "
    "d'écart ; en mode apply, il accorde les droits manquants. Il s'exécute avec l'identité qui "
    "déploie le bundle, qui doit être admin du metastore."
)

add_heading(doc, "3.7 Permissions des jobs", 2)

doc.add_paragraph(
    "Les permissions de chaque job sont sauvegardées (jobs/jobs_permissions.json) et réappliquées "
    "par 09_restore_jobs à la recréation du job. La propriété du job revient à l'identité qui "
    "restaure ; un transfert de propriété reste manuel."
)

doc.add_page_break()


# ── 4. Mise à jour ────────────────────────────────────────────────────────────

add_heading(doc, "4. Procédure de mise à jour", 1)

numbered(doc, "Extraire l'archive, en conservant le dossier lib/ : les notebooks d'export (01, 03, 04, 05, 14) et de restauration (08, 09, 12, 13, 15) en dépendent.")
numbered(doc, "Reporter dans votre databricks.yml vos valeurs (backup_root, host de chaque cible, notification_email, rétentions) et le nouveau bloc driver_node_type_id du job quotidien.")
numbered(doc, "Toujours dans votre databricks.yml : supprimer la variable lib_path (bloc variables et "
              "cibles), remplacer ${var.lib_path} par ${workspace.file_path}/lib dans les paramètres "
              "des jobs, et ajouter lib_path: ${workspace.file_path}/lib aux paramètres du job "
              "dr-backup-monthly (sans effet dans cette version, requis par la suivante).")
numbered(doc, "Toujours dans votre databricks.yml : ajouter le job dr_backup_grants_sync (bloc complet à copier "
              "depuis le databricks.yml de l'archive) et ses trois variables : backup_principal (compte ou "
              "groupe du backup), backup_location (nom de l'External Location du backup), grants_sync_mode "
              "(report, puis apply une fois validé). Voir guide de déploiement §8. De même pour le job "
              "dr_backup_coverage_report et ses variables coverage_output_dir et iac_identities "
              "(facultatives, guide §3.4).")
numbered(doc, "Ajouter le compte du backup au groupe admins du workspace (guide de déploiement §2.6) : "
              "sans ce droit, repos, jobs, pipelines et dossiers des utilisateurs ne sont exportés qu'en partie, "
              "sans erreur (§2.26).")
numbered(doc, "Accorder au compte du backup USE CATALOG sur le catalog system : "
              "GRANT USE CATALOG ON CATALOG system TO `<compte du backup>`.")
numbered(doc, "Vérifier que le quota de vCPU de la famille ESv3 permet 8 vCPU supplémentaires dans la région, et qu'aucune politique de cluster n'interdit Standard_E8s_v3.")
numbered(doc, "databricks bundle validate --target <cible> — vérifier les lignes Host: et User:.")
numbered(doc, "databricks bundle deploy --target <cible>.")
numbered(doc, "Lancer une exécution manuelle de contrôle avant de réactiver la planification. Elle "
              "recopie toutes les tables une fois (§2.13) : prévoir une durée plus longue que d'habitude.")

add_warning(
    doc,
    "ne pas remplacer votre databricks.yml par celui de l'archive : vous perdriez vos chemins "
    "de stockage et votre adresse de notification. Reporter uniquement les blocs modifiés.",
)

add_note(
    doc,
    "lib/ est déployé par databricks bundle deploy avec les notebooks : aucun chemin à "
    "renseigner. Un notebook cherche lib/ dans le dossier voisin du sien : ouvrir les notebooks "
    "depuis le dossier du bundle (…/.bundle/dr-backup/<cible>/files/notebooks). Si vous gardez "
    "une copie des notebooks ailleurs dans le workspace, gardez lib/ à jour à côté d'elle.",
)

add_note(
    doc,
    "le premier run après la mise à jour peut être nettement plus long : il exporte pour la "
    "première fois les volumes et fonctions, et réalise la copie initiale complète des fichiers "
    "des volumes managés. Les runs suivants ne copient que les fichiers modifiés. Le lancer "
    "manuellement et en suivre la durée avant de réactiver la planification.",
)

add_heading(doc, "4.1 Vérification après mise à jour", 2)

bullet(doc, "Statut du run : réussi dès la première tentative.")
bullet(doc, "Metrics du driver : pic de JVM heap usage nettement sous 40 Go, pauses GC basses.")
bullet(doc, "Dossier uc_metadata/ du jour : présence de 05_volumes.sql et 06_functions.sql.")
bullet(doc, "Sortie de 01_uc_metadata : aucun avertissement « lib/uc_ddl.py introuvable ».")
bullet(doc, "Rapport du jour : lire les tables non clonables et en erreur, et décider de leur couverture.")
bullet(doc, "Fichier jobs/jobs_all.json du jour : chaque job contient ses tâches (champ tasks).")
bullet(doc, "Sortie de workspace_config : « Erreurs d'export : 0 ».")
bullet(doc, "Rapport de couverture (diag_03, avec backup_root et backup_principal) : traiter les objets "
            "« à traiter » (guide §3.4) ; contrôler les tables protégées avec diag_04 sous l'identité du "
            "backup (guide §3.5) et rédiger leurs fiches de reconstruction (guide §9.3).")
bullet(doc, "Sortie de 01_uc_metadata : les lignes [SKIP] correspondent bien à vos catalogs fédérés.")

add_note(
    doc,
    "la transmission des graphiques mémoire du driver après le premier run nous permettra de "
    "confirmer la marge disponible sur votre volume de tables.",
)


# ── Écriture ──────────────────────────────────────────────────────────────────

out_dir = os.path.dirname(os.path.abspath(__file__))
out_path = os.path.join(out_dir, "DR_Backup_Notes_de_Version_v4.2.docx")
doc.save(out_path)
print(f"[OK] Notes de version generees : {out_path}")
