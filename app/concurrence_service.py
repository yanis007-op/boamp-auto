"""
concurrenceService — Scoring concurrence + acteurs dominants
"""

import logging
from typing import Literal
from app.config import supabase

logger = logging.getLogger("sekoia.concurrence")


# ─── Niveau de concurrence ────────────────────────────────────────────
def calculer_niveau_concurrence(nombre_concurrents: int) -> Literal["faible", "moyenne", "forte"]:
    """
    Calcule le niveau de concurrence en fonction du nombre de concurrents.
    - 0–5   → faible  (vert)
    - 6–15  → moyenne (orange)
    - 16+   → forte   (rouge)
    """
    if nombre_concurrents <= 5:
        return "faible"
    elif nombre_concurrents <= 15:
        return "moyenne"
    else:
        return "forte"


# ─── Acteurs dominants ────────────────────────────────────────────────
def get_acteurs_dominants(code_naf: str, zone: str, top_n: int = 5) -> list[dict]:
    """
    Retourne le top N des entreprises ayant remporté le plus de marchés
    dans la zone/NAF spécifiée, avec pourcentage du total et montant cumulé.
    """
    try:
        # Récupère tous les compétiteurs pour cette zone + NAF
        competitors_resp = (
            supabase.table("competitors")
            .select("id, siren, nom_entreprise")
            .eq("code_naf", code_naf)
            .execute()
        )

        if not competitors_resp.data:
            return []

        competitor_ids = [c["id"] for c in competitors_resp.data]
        competitor_map = {c["id"]: c for c in competitors_resp.data}

        # Récupère tous les marchés pour ces compétiteurs
        marches_resp = (
            supabase.table("marches_remportes")
            .select("competitor_id, montant")
            .in_("competitor_id", competitor_ids)
            .execute()
        )

        if not marches_resp.data:
            return []

        # Agrège par compétiteur
        aggregation: dict[str, dict] = {}
        total_marches = 0

        for marche in marches_resp.data:
            cid = marche["competitor_id"]
            if cid not in aggregation:
                aggregation[cid] = {"nb_marches": 0, "montant_cumule": 0.0}
            aggregation[cid]["nb_marches"] += 1
            total_marches += 1
            if marche.get("montant"):
                aggregation[cid]["montant_cumule"] += float(marche["montant"])

        # Construit le classement
        classement = []
        for cid, stats in aggregation.items():
            comp = competitor_map.get(cid, {})
            pct = round((stats["nb_marches"] / total_marches * 100), 1) if total_marches > 0 else 0
            classement.append({
                "siren": comp.get("siren", ""),
                "nom_entreprise": comp.get("nom_entreprise", ""),
                "nb_marches": stats["nb_marches"],
                "pourcentage": pct,
                "montant_cumule": stats["montant_cumule"],
                "dominant": stats["nb_marches"] >= 3,  # acteur récurrent
                "alerte_monopole": pct >= 40.0,
            })

        # Trie par nb_marches décroissant
        classement.sort(key=lambda x: x["nb_marches"], reverse=True)
        return classement[:top_n]

    except Exception as e:
        logger.error(f"Erreur calcul acteurs dominants: {e}")
        return []


# ─── Cache check ───────────────────────────────────────────────────────
def analyse_existe_en_cache(zone: str, code_naf: str) -> bool:
    """
    Vérifie si une analyse récente (< 24h) existe déjà pour cette zone + NAF.
    Évite de re-fetcher les APIs externes si les données sont fraîches.
    """
    try:
        resp = (
            supabase.table("analyses_concurrence")
            .select("id, date_analyse")
            .eq("zone_geographique", zone)
            .eq("code_naf", code_naf)
            .order("date_analyse", desc=True)
            .limit(1)
            .execute()
        )
        if resp.data:
            from datetime import datetime, timezone, timedelta
            last = datetime.fromisoformat(resp.data[0]["date_analyse"].replace("Z", "+00:00"))
            age = datetime.now(timezone.utc) - last
            return age < timedelta(hours=24)
    except Exception as e:
        logger.warning(f"Cache check échoué: {e}")
    return False


def sauvegarder_analyse(zone: str, code_naf: str, niveau: str, nb_concurrents: int, user_id=None):
    """Persiste l'analyse en base pour cache et historique."""
    try:
        supabase.table("analyses_concurrence").insert({
            "user_id": user_id,
            "zone_geographique": zone,
            "code_naf": code_naf,
            "niveau_concurrence": niveau,
            "nombre_concurrents": nb_concurrents,
        }).execute()
    except Exception as e:
        logger.warning(f"Sauvegarde analyse échouée: {e}")
