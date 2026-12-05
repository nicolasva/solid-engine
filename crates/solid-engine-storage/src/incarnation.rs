//! AD-5 : le mécanisme d'établissement de l'incarnation (fichier INCARNATION, format, CRC, protocole write/sync/rename/sync_dir)
//! vit désormais dans le crate core (G3-b2, D1172) afin que l'autorité `IncarnationGrant` ne soit constructible nulle part ailleurs.
//! Ce module ne fait que ré-exporter la même API ; format et ordre des écritures sont inchangés.
pub use solid_engine_core::incarnation::file::*;
