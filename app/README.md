# Étude de la Concurrence — Module SEKOIA

## Architecture

```
app/concurrence/
├── __init__.py
├── sirene_service.py          ← API SIRENE + géocodage
├── boamp_concurrence_service.py ← API BOAMP marchés remportés
├── concurrence_service.py     ← Scoring + acteurs dominants + cache
├── concurrence_schemas.py     ← Schémas Pydantic
└── concurrence_router.py      ← Routes FastAPI
```

## Endpoints

| Méthode | Route | Description |
|---------|-------|-------------|
| GET | `/concurrence/search` | Recherche concurrents (NAF + zone) |
| GET | `/concurrence/marches/{siren}` | Marchés remportés par un concurrent |
| GET | `/concurrence/acteurs-dominants` | Top 5 acteurs du marché |
| GET | `/concurrence/niveau` | Calcul niveau concurrence |

## Niveau de concurrence

- **0–5 concurrents** → 🟢 Faible
- **6–15 concurrents** → 🟠 Moyenne  
- **16+ concurrents** → 🔴 Forte

## APIs publiques utilisées (sans clé)

- [API SIRENE INSEE v3](https://api.insee.fr/entreprises/sirene/V3)
- [recherche-entreprises.api.gouv.fr](https://recherche-entreprises.api.gouv.fr) (fallback)
- [api-adresse.data.gouv.fr](https://api-adresse.data.gouv.fr) (géocodage)
- [BOAMP OpenDataSoft](https://boamp-datadila.opendatasoft.com) (marchés)
