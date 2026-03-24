"""
boampConcurrenceService — Marchés remportés via data.gouv.fr (BOAMP attributions)
"""

import logging
import httpx

logger = logging.getLogger("sekoia.boamp_concurrence")

# Dataset BOAMP avis d'attribution sur data.gouv.fr
DATAGOUV_BASE = "https://www.data.gouv.fr/api/1"
# API de recherche BOAMP officielle
BOAMP_SEARCH_BASE = "https://boamp-datadila.opendatasoft.com/api/explore/v2.1/catalog/datasets"


async def get_marches_remportes_by_siren(siren: str, limit: int = 20) -> list[dict]:
    """
    Récupère les marchés remportés par une entreprise (SIREN) via BOAMP.
    Utilise l'API OpenDataSoft du BOAMP (ouverte, sans clé).
    """
    results = []

    try:
        # API BOAMP OpenDataSoft — recherche dans les avis d'attribution
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BOAMP_SEARCH_BASE}/boamp/records",
                params={
                    "where": f'titulaires_siren="{siren}" OR titulaires like "%{siren}%"',
                    "select": "idweb,objet,acheteur,montant,datemaj,gestion,famille,titulaires",
                    "limit": limit,
                    "order_by": "datemaj desc",
                    "timezone": "Europe/Paris",
                },
                headers={"Accept": "application/json"},
            )

            if resp.status_code == 200:
                data = resp.json()
                records = data.get("results", [])
                for rec in records:
                    montant = _extract_montant(rec.get("montant"))
                    results.append({
                        "intitule_marche": rec.get("objet", ""),
                        "acheteur_public": _extract_acheteur(rec.get("acheteur")),
                        "montant": montant,
                        "date_attribution": _extract_date(rec.get("datemaj")),
                        "localisation": rec.get("gestion", ""),
                        "numero_reference": rec.get("idweb", ""),
                    })
            else:
                logger.warning(f"BOAMP HTTP {resp.status_code} pour SIREN {siren}")
                # Fallback: recherche dans les données ouvertes BOAMP
                results = await _fallback_boamp_search(siren, limit)

    except httpx.TimeoutException:
        logger.warning(f"Timeout BOAMP pour SIREN {siren}")
        results = await _fallback_boamp_search(siren, limit)
    except Exception as e:
        logger.error(f"Erreur BOAMP marchés pour SIREN {siren}: {e}")
        results = await _fallback_boamp_search(siren, limit)

    return results


async def _fallback_boamp_search(siren: str, limit: int = 20) -> list[dict]:
    """
    Fallback: recherche dans les datasets data.gouv.fr.
    """
    results = []
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            # Recherche dans le dataset DECP (Données Essentielles de la Commande Publique)
            resp = await client.get(
                "https://www.data.gouv.fr/api/1/datasets/5cd57bf68b4c4179299eb0e9/",
                headers={"Accept": "application/json"},
            )
            # Si accès aux ressources DECP possible
            if resp.status_code == 200:
                pass  # Les données DECP sont en CSV/JSON volumineuses, pas d'API REST directe

            # Alternative: API BOAMP Dila (Recherche textuelle)
            resp2 = await client.get(
                "https://boamp-datadila.opendatasoft.com/api/explore/v2.1/catalog/datasets/boamp/records",
                params={
                    "where": f'siren_acheteur="{siren}" OR annonce like "%{siren}%"',
                    "limit": limit,
                    "order_by": "datemaj desc",
                },
                headers={"Accept": "application/json"},
            )
            if resp2.status_code == 200:
                data = resp2.json()
                for rec in data.get("results", []):
                    results.append({
                        "intitule_marche": rec.get("objet", rec.get("famille", "")),
                        "acheteur_public": _extract_acheteur(rec.get("acheteur")),
                        "montant": _extract_montant(rec.get("montant")),
                        "date_attribution": _extract_date(rec.get("datemaj")),
                        "localisation": rec.get("gestion", ""),
                        "numero_reference": rec.get("idweb", ""),
                    })
    except Exception as e:
        logger.warning(f"Fallback BOAMP échoué pour {siren}: {e}")

    return results


def _extract_montant(montant_raw) -> float | None:
    """Extrait une valeur numérique depuis un champ montant potentiellement complexe."""
    if montant_raw is None:
        return None
    if isinstance(montant_raw, (int, float)):
        return float(montant_raw)
    if isinstance(montant_raw, str):
        import re
        match = re.search(r"[\d\s]+(?:[.,]\d+)?", montant_raw.replace(" ", ""))
        if match:
            try:
                return float(match.group().replace(",", ".").replace(" ", ""))
            except ValueError:
                pass
    if isinstance(montant_raw, dict):
        # Parfois c'est {"valeur": 12345, "devise": "EUR"}
        return float(montant_raw.get("valeur", 0)) or None
    return None


def _extract_acheteur(acheteur_raw) -> str:
    """Extrait le nom de l'acheteur public."""
    if acheteur_raw is None:
        return ""
    if isinstance(acheteur_raw, str):
        return acheteur_raw
    if isinstance(acheteur_raw, dict):
        return acheteur_raw.get("nom", acheteur_raw.get("denominationSociale", ""))
    if isinstance(acheteur_raw, list) and acheteur_raw:
        first = acheteur_raw[0]
        if isinstance(first, dict):
            return first.get("nom", first.get("denominationSociale", ""))
        return str(first)
    return str(acheteur_raw)


def _extract_date(date_raw) -> str | None:
    """Extrait une date ISO depuis un champ date brut."""
    if not date_raw:
        return None
    if isinstance(date_raw, str):
        # Prend les 10 premiers caractères (YYYY-MM-DD)
        return date_raw[:10]
    return None
