# Incarnation, migration et `recover_shard` (G3-b2-R1) — notes de rupture de compatibilité

## Refus de migration (option D, D1345–D1349)

Pour un shard durable (`balanced`, `strict`), `INCARNATION` prouve la continuité du fencing. L'ouverture est **refusée avant toute écriture**
quand le répertoire du shard contient un état (snapshot ou WAL au-delà de l'en-tête) et que `INCARNATION` est **absent**, sans jeton
d'incarnation >= 1 visible dans l'état rejoué. Aucune preuve fiable de l'incarnation maximale déjà utilisée n'existe alors : les jetons purgés,
compactés ou absents du `Shard` présenté sont invisibles. Un `INCARNATION` corrompu est aussi refusé (fichier conservé).

- `SOLID_ENGINE_INCARNATION_MIGRATE=1` **n'autorise plus** cette migration. Elle n'a plus d'effet sur `INCARNATION`.
- Sa portée restante (`engine_gen.rs`) : permettre de finaliser la publication de `ENGINE_GEN` quand au moins un `INCARNATION` valide existe
  (initialisation interrompue). Chaque shard passe ensuite par `establish`, qui applique le refus ci-dessus : la variable ne peut pas fabriquer d'`INCARNATION`.
- Un stockage réellement neuf (aucun snapshot, WAL réduit à l'en-tête, pas d'`INCARNATION`) s'initialise normalement (incarnation 1).
- Limite : un stockage dont tous les fichiers ont été supprimés est indiscernable d'un stockage neuf ; ce cas n'est pas détecté.
- Mode `memory` : inchangé.

Conséquences opérationnelles : les répertoires historiques créés avant l'introduction d'`INCARNATION` (ou dont le fichier a disparu) ne
s'ouvrent plus. Ne pas supprimer ou recréer `INCARNATION` à la main pour contourner le refus (cela fabriquerait une preuve de continuité).
Une procédure de migration hors ligne dotée de preuves adaptées pourra être étudiée séparément ; elle n'existe pas dans cette version.

Garanties préservées : récupération normale avec `INCARNATION` valide (incarnation strictement croissante), refus sûr en cas d'absence,
de corruption, de snapshot ancien ou de contexte d'autorité étranger, aucune écriture lors des refus.

## Répertoire divisé en partitions

Dans un répertoire divisé en partitions ([PARTITIONS.md](PARTITIONS.md)), chaque démarrage donne **la même incarnation à tous les shards**. Le moteur
lit d'abord, sous le verrou du répertoire, l'`INCARNATION` de chaque shard ; chaque shard s'établit ensuite au-dessus de la plus haute. Un démarrage
interrompu peut laisser des valeurs différentes ; le démarrage complet suivant les égalise. Un job garde ainsi le jeton le plus récent quel que soit
le shard qui le sert. Un `INCARNATION` absent ou illisible ferme le répertoire entier : tous les shards ont déjà démarré une fois avant la division.

## Contrat de `recover_shard` (rupture volontaire)

`recover_shard` rend un **shard de récupération**, pas un shard opérationnel :

| Mode | Push | Cancel | Claim / Ack / Nack / Extend |
|------|------|--------|-----------------------------|
| Durable (`balanced`, `strict`), non établi | **refusé** (`shard_not_established`) | **refusé** (`shard_not_established`) | refusé (`shard_not_operational`) |
| Durable établi (`recover_shard_durable`, utilisé par le moteur) | accepté | accepté | acceptés |
| `memory` | accepté (inchangé) | accepté (inchangé) | refusés (`shard_not_operational`) |

Avant ce changement, `Push` et `Cancel` étaient acceptés sur un shard durable non établi. Les intégrateurs qui appelaient `recover_shard`
puis `push`/`cancel` doivent passer par `recover_shard_durable` (autorité de répertoire, établissement durable de l'incarnation).

## Modèle de menace G3 pour la continuité du fencing

Inclus : crashs, paniques, erreurs d'écriture et de synchronisation, concurrence, anciennes réservations après redémarrage, mauvais usage des
API publiques sur stockage intact, métadonnées absentes ou corrompues (refus conservateur).
Exclus : remplacement externe d'`INCARNATION` par une ancienne valeur valide, restauration d'un ancien répertoire sans procédure qualifiée, modification malveillante des fichiers.
Réserve R-G3B2-INC-ROLLBACK-1 : un répertoire cloné, ou une copie ancienne remise en service, repart de la même incarnation que l'original.
La collision est désormais **démontrée** : le même jeton est remis à deux workers, et une ancienne réservation redevient valide quand le job est
réservé de nouveau (`e2e shared`, dans `qualification/`). Le moteur ne peut pas la détecter. Réserve non corrigée ; acceptée sous condition d'une
isolation stricte : la procédure obligatoire est dans [DURABILITY.md](DURABILITY.md#copies-clones-and-restored-backups).
