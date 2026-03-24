"""
sireneService — Appels API SIRENE (INSEE) + géocodage API Adresse
"""

import logging
import httpx
from typing import Optional

logger = logging.getLogger("sekoia.sirene")

# API SIRENE v3 (ouverte, pas de clé requise)
SIRENE_BASE = "https://api.insee.fr/entreprises/sirene/V3"
# API Adresse gouv (géocodage, totalement ouverte)
GEOCODE_BASE = "https://api-adresse.data.gouv.fr/search/"


async def geocode_adresse(adresse: str, code_postal: Optional[str] = None) -> tuple[Optional[float], Optional[float]]:
    """Géocode une adresse via l'API Adresse du gouvernement."""
    try:
        query = adresse
        if code_postal:
            query += f" {code_postal}"
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(GEOCODE_BASE, params={"q": query, "limit": 1})
            resp.raise_for_status()
            data = resp.json()
            features = data.get("features", [])
            if features:
                coords = features[0]["geometry"]["coordinates"]
                return float(coords[1]), float(coords[0])  # lat, lon
    except Exception as e:
        logger.warning(f"Géocodage échoué pour '{adresse}': {e}")
    return None, None


async def search_competitors_by_naf_and_zone(
    code_naf: str,
    code_postal: str,
    rayon: int = 20,
    nombre: int = 50
) -> list[dict]:
    """
    Interroge l'API SIRENE pour trouver les entreprises actives
    par code NAF et zone géographique (code postal).

    Retourne une liste de dicts avec les infos de chaque entreprise.
    """
    results = []

    # Détermine le département à partir du code postal
    departement = code_postal[:2] if len(code_postal) >= 2 else code_postal

    # Construction de la requête SIRENE — recherche par NAF + département
    params = {
        "q": f"activitePrincipaleEtablissement:{code_naf.replace('.', '')} AND codePostalEtablissement:{code_postal[:2]}*",
        "nombre": nombre,
        "champs": "siren,siret,denominationUniteLegale,activitePrincipaleEtablissement,"
                  "adresseEtablissement,etatAdministratifEtablissement,codePostalEtablissement,"
                  "libelleCommuneEtablissement",
        "facette.champ": "etatAdministratifEtablissement",
    }

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            # Note : SIRENE v3 nécessite une clé OAuth depuis 2024
            # Fallback sur le portail recherche-entreprises si SIRENE échoue
            resp = await client.get(
                f"{SIRENE_BASE}/siret",
                params=params,
                headers={"Accept": "application/json"},
            )

            if resp.status_code == 401:
                # Fallback: API recherche-entreprises.api.gouv.fr (ouverte)
                return await _fallback_recherche_entreprises(code_naf, code_postal, nombre)

            if resp.status_code == 200:
                data = resp.json()
                etablissements = data.get("etablissements", [])
                for etab in etablissements:
                    ul = etab.get("uniteLegale", {})
                    addr = etab.get("adresseEtablissement", {})

                    # Construire l'adresse complète
                    num = addr.get("numeroVoieEtablissement", "") or ""
                    type_voie = addr.get("typeVoieEtablissement", "") or ""
                    libelle_voie = addr.get("libelleVoieEtablissement", "") or ""
                    adresse = f"{num} {type_voie} {libelle_voie}".strip()

                    ville = addr.get("libelleCommuneEtablissement", "")
                    cp = addr.get("codePostalEtablissement", "")
                    nom = (ul.get("denominationUniteLegale") or
                           f"{ul.get('prenomUsuelUniteLegale', '')} {ul.get('nomUniteLegale', '')}".strip())
                    statut = "active" if etab.get("etatAdministratifEtablissement") == "A" else "fermée"

                    # Géocodage
                    lat, lon = await geocode_adresse(adresse, cp)

                    results.append({
                        "siren": etab.get("siren", ""),
                        "siret": etab.get("siret", ""),
                        "nom_entreprise": nom,
                        "code_naf": etab.get("activitePrincipaleEtablissement", code_naf),
                        "adresse": adresse,
                        "ville": ville,
                        "code_postal": cp,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": statut,
                    })
            else:
                logger.warning(f"SIRENE HTTP {resp.status_code} — fallback activé")
                return await _fallback_recherche_entreprises(code_naf, code_postal, nombre)

    except httpx.TimeoutException:
        logger.error("Timeout SIRENE — fallback activé")
        return await _fallback_recherche_entreprises(code_naf, code_postal, nombre)
    except Exception as e:
        logger.error(f"Erreur SIRENE: {e}")
        return await _fallback_recherche_entreprises(code_naf, code_postal, nombre)

    return results


async def _fallback_recherche_entreprises(
    code_naf: str,
    code_postal: str,
    nombre: int = 50
) -> list[dict]:
    """
    Fallback : API recherche-entreprises.api.gouv.fr (ouverte, sans clé).
    https://recherche-entreprises.api.gouv.fr/search
    """
    results = []
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                "https://recherche-entreprises.api.gouv.fr/search",
                params={
                    "activite_principale": code_naf,
                    "code_postal": code_postal,
                    "per_page": min(nombre, 25),
                    "page": 1,
                    "etat_administratif": "A",  # actifs uniquement
                },
                headers={"Accept": "application/json"},
            )
            resp.raise_for_status()
            data = resp.json()
            items = data.get("results", [])

            for item in items:
                # Récupère le siège ou premier établissement
                siege = item.get("siege", {})
                adresse = siege.get("adresse", "")
                ville = siege.get("libelle_commune", "")
                cp = siege.get("code_postal", "")
                lat = siege.get("latitude")
                lon = siege.get("longitude")

                if lat is None or lon is None:
                    lat, lon = await geocode_adresse(adresse, cp)

                results.append({
                    "siren": item.get("siren", ""),
                    "siret": siege.get("siret", ""),
                    "nom_entreprise": item.get("nom_complet") or item.get("nom_raison_sociale", ""),
                    "code_naf": item.get("activite_principale", code_naf),
                    "adresse": adresse,
                    "ville": ville,
                    "code_postal": cp,
                    "latitude": float(lat) if lat else None,
                    "longitude": float(lon) if lon else None,
                    "statut": "active" if item.get("etat_administratif") == "A" else "fermée",
                })

    except Exception as e:
        logger.error(f"Erreur fallback recherche-entreprises: {e}")

    return results
