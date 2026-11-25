# lib/steps.py
"""Étapes du daily : mise en forme de leurs erreurs. Sans dépendance (importé par 00_orchestrator)."""


def step_error_text(error, limit: int = 1000) -> str:
    """Erreur d'une étape, lisible dans le rapport : sans la pile Java que dbutils.notebook.run
    ajoute (elle noyait la cause sur vingt lignes), et bornée."""
    import re
    text = " ".join(str(error or "").split())
    text = re.split(r"\s+at (?:com|org|java|py4j|scala|shaded)[\w.$/]*\(", text, maxsplit=1)[0].strip()
    return text[:limit] or "erreur sans message"
