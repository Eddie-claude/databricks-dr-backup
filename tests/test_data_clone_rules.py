# tests/test_data_clone_rules.py
"""Règles pures de 02_data_clone, extraites du notebook entre leurs marqueurs."""
from pathlib import Path

SRC = (Path(__file__).resolve().parent.parent / "notebooks" / "02_data_clone.py").read_text(encoding="utf-8")
NS = {}
exec(SRC.split("# >>> REGLES CLONE")[1].split("# <<< REGLES CLONE")[0], NS)
should_flush, short = NS["should_flush"], NS["_short"]


def test_flush_every_50_tables():
    assert should_flush(pending=50, last_flush=0, now=1) is True
    assert should_flush(pending=49, last_flush=0, now=1) is False


def test_flush_after_two_minutes_even_with_few_tables():
    # Run lent (grosses tables) : la reprise ne doit pas perdre plus de 2 minutes de travail
    assert should_flush(pending=3, last_flush=0, now=121) is True
    assert should_flush(pending=0, last_flush=0, now=999) is False


def test_error_message_drops_jvm_stacktrace_and_is_bounded():
    err = Exception("[DELTA_X] boom\nUser does not have SELECT.\n\nJVM stacktrace:\norg.apache\n\tat x" + "y" * 5000)
    assert short(err) == "[DELTA_X] boom User does not have SELECT."
    assert len(short(Exception("z" * 5000))) == 2000


# ── DEEP CLONE refusé ────────────────────────────────────────────────────

clone_failure = NS["clone_failure"]


def test_unsupported_source_is_skipped_but_keeps_its_error_and_says_data_not_saved():
    # Une table à filtre de lignes arrivait ici avec la raison « vue ou format non cloneable » :
    # ses données n'étaient pas sauvegardées, sans que rien ne le dise.
    err = "[DELTA_CLONE_UNSUPPORTED_SOURCE] Unsupported clone source 'c.rh.salaires'"
    entry = clone_failure(err)
    assert entry["status"] == "skipped"
    assert entry["error"] == err
    assert "NON sauvegardées" in entry["reason"]


def test_other_failures_are_errors():
    assert clone_failure("[DELTA_X] something broke") == {"status": "error", "error": "[DELTA_X] something broke"}


def test_permission_failures_get_a_readable_reason():
    # Cas client : table sans droits du compte de backup, cause illisible dans le rapport
    for err in ("[PERMISSION_DENIED] User does not have SELECT on Table",
                "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE SCHEMA"):
        entry = clone_failure(err)
        assert entry["status"] == "error" and entry["error"] == err
        assert "droits insuffisants" in entry["reason"]
    assert "introuvable" in clone_failure("[TABLE_OR_VIEW_NOT_FOUND] The table c.s.t cannot be found")["reason"]


def test_error_message_is_never_empty():
    # Cas client : table en erreur avec une cause vide dans le rapport
    assert short(Exception()) == "Exception sans message"
    assert short(KeyError()) == "KeyError sans message"
    assert clone_failure("") == {"status": "error", "error": "erreur sans message"}


# ── Clé de version source (skip du DEEP CLONE si rien n'a changé) ────────

source_version_key = NS["source_version_key"]


def test_recreated_table_with_same_version_number_is_not_skipped():
    # DROP + CREATE remet la version à 0 : au même numéro qu'hier, le clone était sauté et le
    # backup gardait les données de l'ancienne table. L'horodatage du commit les distingue.
    old = source_version_key(2, "2026-10-06T10:00:00.000+00:00")
    new = source_version_key(2, "2026-10-07T09:30:00.000+00:00")
    assert old != new


def test_same_commit_gives_same_key():
    assert source_version_key(5, "2026-10-07T09:30:00") == source_version_key(5, "2026-10-07T09:30:00")


# ── Re-clone complet ─────────────────────────────────────────────────────

needs_full_reclone, reclone_archive_path = NS["needs_full_reclone"], NS["reclone_archive_path"]


def test_column_mapping_change_needs_full_reclone():
    # Le clone incrémental vers la copie existante échouait chaque jour (cas client exploit_lab)
    assert needs_full_reclone("[DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE] Changing column "
                              "mapping mode from 'none' to 'name' is not supported.")
    assert not needs_full_reclone("[PERMISSION_DENIED] User does not have SELECT")


def test_previous_copy_is_archived_outside_the_restore_tree():
    # Sous incremental/_reclone_archive : ignoré par 07 (dossiers « _ »), historique conservé
    assert reclone_archive_path("abfss://c@a/backup", "2026-10-06", "cat.sch.tbl") == \
        "abfss://c@a/backup/incremental/_reclone_archive/2026-10-06/cat/sch/tbl"


# ── Exception sans message : origine dans la pile JVM (retour datalab du 25.11) ──

def test_empty_message_falls_back_to_the_jvm_stack_origin():
    # « IllegalArgumentException sans message » ne disait pas d'où venait l'erreur
    class IllegalArgumentException(Exception):
        def __str__(self):
            return ("\n\nJVM stacktrace:\njava.lang.IllegalArgumentException\n"
                    "\tat com.databricks.sql.transaction.tahoe.DeltaLog.forTable(DeltaLog.scala:812)\n"
                    "\tat com.databricks.sql.CloneTableCommand.run(CloneTableCommand.scala:95)\n"
                    + "\tat org.apache.spark.X.y(X.scala:1)\n" * 50)
    msg = short(IllegalArgumentException())
    assert msg.startswith("IllegalArgumentException sans message — origine : java.lang.IllegalArgumentException")
    assert "DeltaLog.forTable(DeltaLog.scala:812)" in msg and "CloneTableCommand.run" in msg
    assert len(msg) < 700


def test_empty_message_uses_the_exception_stack_attribute_when_str_is_empty():
    class IllegalArgumentException(Exception):
        def getStackTrace(self):
            return "java.lang.IllegalArgumentException\n\tat a.B.c(B.scala:1)\n\tat d.E.f(E.scala:2)"
    assert "a.B.c(B.scala:1)" in short(IllegalArgumentException())
