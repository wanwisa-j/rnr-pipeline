-- REFERENCE COPY — DO NOT APPLY.  The table already exists in the base DB.
-- Owner: flood-insurance-assessment — /fs2/thanakit/flood-insurance-assessment/sql/003_create_rnr.sql
-- Registered in common-db-service as resource `rnr` (GET, search, PUT) — /api/v1/rice_insurance/rnr
-- Copied on 2026-12-04 so this pipeline's contract is readable offline; the owner's file is the source of truth.

CREATE TABLE IF NOT EXISTS rice_insurance.rnr (
    activity_id             text             NOT NULL,
    project_year            integer          NOT NULL,
    predicted_rice_area     double precision,
    predicted_nonrice_area  double precision,
    probability_rice        double precision,
    probability_nonrice     double precision,
    geometry_rice           public.geometry(geometry, 4326),
    geometry_nonrice        public.geometry(geometry, 4326),
    CONSTRAINT pk_rnr PRIMARY KEY (project_year, activity_id)
);
CREATE INDEX IF NOT EXISTS idx_rnr_activity_id ON rice_insurance.rnr (activity_id);
CREATE INDEX IF NOT EXISTS idx_rnr_geometry_rice_gist ON rice_insurance.rnr USING gist (geometry_rice);
-- Areas in rai; probability_* = area share of rice / non-rice in the parcel; empty geometry stored as NULL.
