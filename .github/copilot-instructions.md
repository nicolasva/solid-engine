# Instructions pour SolidEngine

## Qualité du code : corriger la cause, pas masquer le warning

L'objectif est un code propre, pas seulement une compilation sans warnings.

- Aucun `#[allow(dead_code)]` ni `#[allow(unused...)]` pour masquer du code inutile : supprimer le code mort, les imports et les abstractions superflues.
- Aucun `#[allow(clippy::...)]` sans analyse technique : corriger à la source (structure de paramètres, restructuration, etc.).
- Aucun code conservé par anticipation d'un développement futur.
- Tout bloc `unsafe` porte un commentaire `// SAFETY:` qui énonce ses préconditions (`clippy::undocumented_unsafe_blocks`, vérifié en CI) ; préférer une version sans `unsafe` quand elle existe.
- Aucune désactivation globale des warnings (`#![allow(...)]`, `RUSTFLAGS=-A...`).
- Code utilisé seulement sous une feature ou un OS : l'isoler avec `#[cfg(...)]` aligné sur ses appelants.
- Helper partagé par un seul test : le déplacer dans ce test.
- Toute exception doit être locale, documentée et justifiée techniquement (préférer `#[expect(...)]` avec une raison).
- Les fichiers générés se corrigent dans leur générateur, jamais à la main.

## Garanties à préserver

Ne jamais modifier, pour faire disparaître un warning : les garanties de durabilité, les invariants (leases, fencing), les formats persistants (WAL, snapshots), ni les chemins critiques. Ne pas supprimer aveuglément les mécanismes de qualification (tests de faute, witnesses, features de diagnostic).

## Contrôles attendus avant tout commit

- `cargo fmt --all -- --check`
- `cargo check --workspace --all-targets`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
- Builds des features compatibles (production et mécanismes expérimentaux), y compris le code `target_os = "linux"` (cross-check depuis macOS).
- `scripts/check_each_feature.sh` (chaque feature seule, `-D warnings`), avec un `CARGO_TARGET_DIR` dédié ; pour Linux : `--target x86_64-unknown-linux-gnu`.

## Modularisation

Avant d'extraire un module en bibliothèque indépendante (WAL, snapshot, SPSC, MPSC), faire un audit de qualité : ne pas transférer de code mort, d'abstraction inutilisée ni de suppression de warning.
