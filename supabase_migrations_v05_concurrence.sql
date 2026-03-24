-- ═══════════════════════════════════════════════════════
-- SEKOIA — Étude de la Concurrence
-- Migration v0.5 — Tables concurrence
-- ═══════════════════════════════════════════════════════

-- 1. Entreprises concurrentes identifiées
CREATE TABLE IF NOT EXISTS competitors (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  siren VARCHAR(9) NOT NULL UNIQUE,
  siret VARCHAR(14),
  nom_entreprise TEXT NOT NULL,
  code_naf VARCHAR(10),
  adresse TEXT,
  ville TEXT,
  code_postal VARCHAR(5),
  latitude DECIMAL(10, 7),
  longitude DECIMAL(10, 7),
  statut TEXT DEFAULT 'active',
  created_at TIMESTAMPTZ DEFAULT now(),
  updated_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_competitors_siren ON competitors(siren);
CREATE INDEX IF NOT EXISTS idx_competitors_code_naf ON competitors(code_naf);
CREATE INDEX IF NOT EXISTS idx_competitors_code_postal ON competitors(code_postal);

-- 2. Marchés remportés par les concurrents
CREATE TABLE IF NOT EXISTS marches_remportes (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  competitor_id UUID REFERENCES competitors(id) ON DELETE CASCADE,
  intitule_marche TEXT,
  acheteur_public TEXT,
  montant DECIMAL(15, 2),
  date_attribution DATE,
  localisation TEXT,
  numero_reference TEXT,
  created_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_marches_competitor ON marches_remportes(competitor_id);
CREATE INDEX IF NOT EXISTS idx_marches_date ON marches_remportes(date_attribution);

-- 3. Analyses de concurrence par recherche
CREATE TABLE IF NOT EXISTS analyses_concurrence (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID,
  zone_geographique TEXT,
  code_naf TEXT,
  niveau_concurrence TEXT CHECK (niveau_concurrence IN ('faible','moyenne','forte')),
  nombre_concurrents INTEGER,
  date_analyse TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_analyses_user ON analyses_concurrence(user_id);
CREATE INDEX IF NOT EXISTS idx_analyses_zone_naf ON analyses_concurrence(zone_geographique, code_naf);

-- 4. Enable RLS
ALTER TABLE competitors ENABLE ROW LEVEL SECURITY;
ALTER TABLE marches_remportes ENABLE ROW LEVEL SECURITY;
ALTER TABLE analyses_concurrence ENABLE ROW LEVEL SECURITY;

-- 5. Policies service_role
DROP POLICY IF EXISTS "Service role full access on competitors" ON competitors;
CREATE POLICY "Service role full access on competitors"
  ON competitors FOR ALL USING (true) WITH CHECK (true);

DROP POLICY IF EXISTS "Service role full access on marches_remportes" ON marches_remportes;
CREATE POLICY "Service role full access on marches_remportes"
  ON marches_remportes FOR ALL USING (true) WITH CHECK (true);

DROP POLICY IF EXISTS "Service role full access on analyses_concurrence" ON analyses_concurrence;
CREATE POLICY "Service role full access on analyses_concurrence"
  ON analyses_concurrence FOR ALL USING (true) WITH CHECK (true);
