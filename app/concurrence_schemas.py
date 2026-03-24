"""
Schémas Pydantic pour l'étude de la concurrence.
"""

from typing import Optional
from pydantic import BaseModel


class CompetitorOut(BaseModel):
    id: str
    siren: str
    siret: Optional[str] = None
    nom_entreprise: str
    code_naf: Optional[str] = None
    adresse: Optional[str] = None
    ville: Optional[str] = None
    code_postal: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    statut: Optional[str] = "active"
    nb_marches: Optional[int] = 0


class MarcheOut(BaseModel):
    id: str
    competitor_id: str
    intitule_marche: Optional[str] = None
    acheteur_public: Optional[str] = None
    montant: Optional[float] = None
    date_attribution: Optional[str] = None
    localisation: Optional[str] = None
    numero_reference: Optional[str] = None


class ConcurrenceAnalyseOut(BaseModel):
    zone: str
    code_naf: str
    nb_concurrents: int
    nb_avec_marches: int
    niveau: str  # faible | moyenne | forte
    competitors: list[CompetitorOut]
    depuis_cache: bool = False


class ActeurDominantOut(BaseModel):
    rang: int
    siren: str
    nom_entreprise: str
    nb_marches: int
    pourcentage: float
    montant_cumule: float
    dominant: bool
    alerte_monopole: bool
