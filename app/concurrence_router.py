"""
Routeur FastAPI — Étude de la Concurrence
"""

import logging
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, Query

from app.config import supabase
from app.auth.dependencies import get_current_user
from app.concurrence.sirene_service import search_competitors_by_naf_and_zone
from app.concurrence.boamp_concurrence_service import get_marches_remportes_by_siren
from app.concurrence.concurrence_service import (
    calculer_niveau_concurrence,
    get_acteurs_dominants,
    analyse_existe_en_cache,
    sauvegarder_analyse,
)

logger = logging.getLogger("sekoia.concurrence")
router = APIRouter()


# ──────────────────────────────────────────────────────────────────────
# GET /concurrence/search — Recherche de concurrents (SIRENE + cache)
# ──────────────────────────────────────────────────────────────────────
@router.get("/search", summary="Rechercher les concurrents par NAF + zone")
async def search_concurrents(
    code_naf: str = Query(..., description="Code NAF (ex: 71.12B)"),
    zone: str = Query(..., description="Code postal ou ville (ex: 75013 ou Lyon)"),
    rayon: int = Query(20, description="Rayon en km"),
    force_refresh: bool = Query(False, description="Forcer le rechargement depuis les APIs"),
    current_user: dict = Depends(get_current_user),
):
    """
    Recherche les entreprises concurrentes par code NAF et zone géographique.

    - Vérifie d'abord le cache Supabase (données < 24h)
    - Si cache vide ou périmé, interroge l'API SIRENE (ou fallback)
    - Stocke les résultats dans la table `competitors`
    - Enrichit avec le nombre de marchés remportés
    """
    depuis_cache = False

    # ── 1. Vérifie le cache ───────────────────────────────────────────
    if not force_refresh and analyse_existe_en_cache(zone, code_naf):
        depuis_cache = True
        logger.info(f"Cache HIT — zone={zone} naf={code_naf}")
    else:
        # ── 2. Fetch API SIRENE ───────────────────────────────────────
        logger.info(f"Fetch SIRENE — zone={zone} naf={code_naf}")
        try:
            api_results = await search_competitors_by_naf_and_zone(
                code_naf=code_naf,
                code_postal=zone if zone.isdigit() else zone,
                rayon=rayon,
            )
        except Exception as e:
            logger.error(f"Erreur SIRENE: {e}")
            api_results = []

        # ── 3. Upsert dans Supabase ───────────────────────────────────
        for comp in api_results:
            if not comp.get("siren"):
                continue
            try:
                supabase.table("competitors").upsert(
                    {
                        "siren": comp["siren"],
                        "siret": comp.get("siret"),
                        "nom_entreprise": comp["nom_entreprise"] or "Entreprise inconnue",
                        "code_naf": comp.get("code_naf", code_naf),
                        "adresse": comp.get("adresse"),
                        "ville": comp.get("ville"),
                        "code_postal": comp.get("code_postal"),
                        "latitude": comp.get("latitude"),
                        "longitude": comp.get("longitude"),
                        "statut": comp.get("statut", "active"),
                    },
                    on_conflict="siren",
                ).execute()
            except Exception as e:
                logger.warning(f"Upsert competitor {comp.get('siren')} échoué: {e}")

    # ── 4. Lit depuis Supabase (source de vérité) ─────────────────────
    try:
        # Filtre par code_naf + zone (code_postal commence par les 2 premiers chiffres)
        dept = zone[:2] if len(zone) >= 2 else zone
        query = (
            supabase.table("competitors")
            .select("*")
            .eq("code_naf", code_naf)
        )
        if zone.isdigit():
            query = query.like("code_postal", f"{dept}%")

        resp = query.order("nom_entreprise").execute()
        competitors_data = resp.data or []
    except Exception as e:
        logger.error(f"Lecture Supabase competitors: {e}")
        competitors_data = []

    # ── 5. Enrichit avec nb_marches ───────────────────────────────────
    for comp in competitors_data:
        try:
            nb = (
                supabase.table("marches_remportes")
                .select("id", count="exact")
                .eq("competitor_id", comp["id"])
                .execute()
            )
            comp["nb_marches"] = nb.count or 0
        except Exception:
            comp["nb_marches"] = 0

    nb_total = len(competitors_data)
    nb_avec_marches = sum(1 for c in competitors_data if c.get("nb_marches", 0) > 0)
    niveau = calculer_niveau_concurrence(nb_total)

    # ── 6. Sauvegarde l'analyse ───────────────────────────────────────
    if not depuis_cache:
        sauvegarder_analyse(
            zone=zone,
            code_naf=code_naf,
            niveau=niveau,
            nb_concurrents=nb_total,
            user_id=current_user.get("sub"),
        )

    return {
        "zone": zone,
        "code_naf": code_naf,
        "nb_concurrents": nb_total,
        "nb_avec_marches": nb_avec_marches,
        "niveau": niveau,
        "competitors": competitors_data,
        "depuis_cache": depuis_cache,
    }


# ──────────────────────────────────────────────────────────────────────
# GET /concurrence/marches/{siren} — Marchés remportés par un concurrent
# ──────────────────────────────────────────────────────────────────────
@router.get("/marches/{siren}", summary="Marchés remportés par un concurrent")
async def get_marches_concurrent(
    siren: str,
    force_refresh: bool = Query(False),
    current_user: dict = Depends(get_current_user),
):
    """
    Retourne les marchés publics remportés par un concurrent (SIREN).
    Utilise le cache Supabase si des données existent déjà.
    """
    # ── 1. Trouve le competitor_id ────────────────────────────────────
    try:
        comp_resp = (
            supabase.table("competitors")
            .select("id, nom_entreprise")
            .eq("siren", siren)
            .limit(1)
            .execute()
        )
        if not comp_resp.data:
            raise HTTPException(status_code=404, detail=f"Concurrent SIREN {siren} non trouvé")

        competitor_id = comp_resp.data[0]["id"]
        nom = comp_resp.data[0]["nom_entreprise"]
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    # ── 2. Vérifie le cache ───────────────────────────────────────────
    cache_resp = (
        supabase.table("marches_remportes")
        .select("*")
        .eq("competitor_id", competitor_id)
        .order("date_attribution", desc=True)
        .execute()
    )

    if not force_refresh and cache_resp.data:
        return {
            "siren": siren,
            "nom_entreprise": nom,
            "nb_marches": len(cache_resp.data),
            "marches": cache_resp.data,
            "depuis_cache": True,
        }

    # ── 3. Fetch BOAMP ────────────────────────────────────────────────
    try:
        marches_api = await get_marches_remportes_by_siren(siren)
    except Exception as e:
        logger.error(f"Erreur BOAMP pour {siren}: {e}")
        marches_api = []

    # ── 4. Upsert dans Supabase ───────────────────────────────────────
    saved = []
    for marche in marches_api:
        try:
            ins = supabase.table("marches_remportes").insert({
                "competitor_id": competitor_id,
                "intitule_marche": marche.get("intitule_marche"),
                "acheteur_public": marche.get("acheteur_public"),
                "montant": marche.get("montant"),
                "date_attribution": marche.get("date_attribution"),
                "localisation": marche.get("localisation"),
                "numero_reference": marche.get("numero_reference"),
            }).execute()
            if ins.data:
                saved.extend(ins.data)
        except Exception as e:
            logger.warning(f"Insert marché échoué: {e}")

    # Relit depuis Supabase
    final = (
        supabase.table("marches_remportes")
        .select("*")
        .eq("competitor_id", competitor_id)
        .order("date_attribution", desc=True)
        .execute()
    )

    return {
        "siren": siren,
        "nom_entreprise": nom,
        "nb_marches": len(final.data) if final.data else 0,
        "marches": final.data or [],
        "depuis_cache": False,
    }


# ──────────────────────────────────────────────────────────────────────
# GET /concurrence/acteurs-dominants — Top N acteurs du marché
# ──────────────────────────────────────────────────────────────────────
@router.get("/acteurs-dominants", summary="Top acteurs dominants sur ce marché")
def get_top_acteurs(
    code_naf: str = Query(...),
    zone: str = Query(...),
    top_n: int = Query(5, ge=1, le=20),
    current_user: dict = Depends(get_current_user),
):
    """
    Retourne le classement des acteurs ayant remporté le plus de marchés
    dans la zone et le secteur NAF spécifiés.
    """
    acteurs = get_acteurs_dominants(code_naf=code_naf, zone=zone, top_n=top_n)

    # Ajoute le rang
    for i, acteur in enumerate(acteurs, start=1):
        acteur["rang"] = i

    return {
        "code_naf": code_naf,
        "zone": zone,
        "acteurs": acteurs,
        "alerte_monopole": any(a["alerte_monopole"] for a in acteurs),
        "acteur_dominant_nom": next(
            (a["nom_entreprise"] for a in acteurs if a["alerte_monopole"]), None
        ),
    }


# ──────────────────────────────────────────────────────────────────────
# GET /concurrence/niveau — Calcul simple du niveau de concurrence
# ──────────────────────────────────────────────────────────────────────
@router.get("/niveau", summary="Calcule le niveau de concurrence")
def get_niveau_concurrence(
    nb_concurrents: int = Query(..., ge=0),
    current_user: dict = Depends(get_current_user),
):
    niveau = calculer_niveau_concurrence(nb_concurrents)
    return {
        "nb_concurrents": nb_concurrents,
        "niveau": niveau,
        "couleur": {"faible": "green", "moyenne": "orange", "forte": "red"}[niveau],
    }
