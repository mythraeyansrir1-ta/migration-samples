# Architecture
Synthetic financial-services data mart with raw, stage, core, feature, mart, and audit layers.
The ingestion scripts land records; normalization and enrichment build core entities; feature
jobs feed scoring, lifecycle and portfolio reporting. Oozie workflows orchestrate dependencies.
