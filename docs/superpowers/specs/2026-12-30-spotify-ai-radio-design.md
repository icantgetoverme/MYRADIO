# Design Document — Radio Spotify Personnalisée en Rust

**Date :** 2026-12-30  
**Statut :** Approuvé  
**Taille du projet :** Projet complet  

---

## 1. Intention & Pourquoi

Créer une **station de radio en ligne personnelle, continue (24/7)** hébergée sur un serveur distant et écrite en **Rust** pour la performance.  
La radio analyse l'ensemble de l'activité Spotify du propriétaire sur les **365 derniers jours**, comprend ses goûts et ses habitudes d'écoute **selon l'heure de la journée** (moods dynamiques), et diffuse un flux audio continu avec de **vraies transitions DJ** (loops intelligentes, time-stretching, bass swap, mix harmonique).  
N'importe qui peut ouvrir la page web pour écouter la radio et cliquer sur **Open in Spotify** pour retrouver le morceau sur son propre compte.

---

## 2. Objectifs, Non-Objectifs & Anti-Objectifs

### Objectifs (v1)
- **Profil 365 jours glissants (propriétaire uniquement) :**
  - Import initial protégé (admin) de l'export JSON Spotify (*Extended Streaming History* / *Account Data*) contenant chaque écoute avec horodatage exact, durée d'écoute et skips.
  - Tracker temps réel en arrière-plan via l'API Spotify (`recently-played` / `currently-playing`) avec le compte du propriétaire pour maintenir la fenêtre de 365 jours à jour.
- **Moods selon l'heure :**
  - Analyse des habitudes par tranche horaire sur les 365 jours (ex. matin calme, après-midi productif, soirée énergique, nuit chill) pour piloter automatiquement la sélection.
- **Architecture audio découplée de Spotify (`trait AudioSource`) :**
  - La diffusion audio est indépendante de Spotify ; Spotify sert uniquement de source d'historique/goûts et de destination via le bouton **Open in Spotify**.
  - Sources actives par défaut en v1 : **bibliothèque audio locale sur le serveur** (FLAC/MP3) + **Audius API** (catalogue ouvert en streaming REST), avec possibilité d'ajouter d'autres sources (ex. Jamendo / Free Music Archive) sans toucher au moteur de mixage.
- **Identification & lien Spotify automatique :**
  - Pour tout morceau qui ne possède pas encore d'ID Spotify : résolution via **MusicBrainz** (ISRC / métadonnées) + **Odesli (`song.link`)** pour récupérer l'URL Spotify (avec empreinte **AcoustID / Chromaprint** en fallback pour les fichiers locaux mal tagués, et `GET /search` Spotify si configuré).
- **Moteur de mixage DJ avancé en Rust :**
  - Analyse audio côté serveur (BPM, grille rythmique / downbeats, énergie, bande vocale, tonalité Camelot, loudness EBU R128).
  - Transitions intelligentes entre **A** (sortant) et **B** (entrant) incluant les 6 améliorations validées :
    1. **Sélection de la meilleure *bar* de sortie** (mesure rythmique et sans voix dans les 16–32 dernières secondes plutôt que la toute dernière).
    2. **Phrasage musical (4 ou 8 bars)** déclenché sur un temps 1 (*downbeat*).
    3. **Ajustement progressif du BPM** (`rubberband`) avec garde-fou **±10 %** (ou ratio half/double-time) ; au-delà, **echo-out / filtre passe-haut** sur la dernière mesure de **A** puis drop net de **B**.
    4. **Stratégie volume d'intro (`LUFS` des 8 premières mesures de B)** :
       - Intro normale → crossfade propre entre la loop de **A** et **B**.
       - Intro trop basse → lancement direct de **B** par-dessus la loop de **A**, puis fade-out de la loop de **A** après quelques mesures de **B**.
    5. **Bass swap (EQ 3 bandes)** : coupure des basses (< ~200 Hz) sur **A** à l'entrée du kick de **B**.
    6. **Harmonic mixing (roue de Camelot)** + **soft-limiter** anti-clipping sur le bus master.
- **Diffusion continue & Interface Web publique :**
  - Flux audio live continu (HLS ou stream HTTP continu) accessible à tous sans connexion.
  - Interface web légère : lecteur live, pochette, titre, artiste, mood actuel, BPM/clé Camelot, et bouton **Open in Spotify**.
  - Endpoint admin protégé (clé API/mot de passe) pour l'import JSON 365j et la config OAuth Spotify du propriétaire.

### Non-Objectifs (v1)
- **Voix d'animateur / DJ IA :** reportée à une v2 (un slot d'insertion audio avec *ducking* automatique est prévu dès la v1 dans le pipeline de mixage).
- **Connexion Spotify multi-utilisateurs / bouton `+` direct :** écartée en v1 (en raison du plafond de 5 utilisateurs OAuth en mode Développement imposé par Spotify en 2026) — remplacée par le bouton universel **Open in Spotify**.
- **Contrôle individuel de lecture par auditeur :** vraie radio live synchronisée pour tout le monde.
- **Extraction / ripping non autorisé :** aucune dépendance envers `monochrome.st`, bots Telegram, rippers web ou torrents.

### Anti-Objectifs
- Ne pas utiliser le *Spotify Web Playback SDK* comme lecteur audio.
- Ne pas dépendre des endpoints Spotify dépréciés (`/audio-features`, `/audio-analysis`, `/recommendations`, `preview_url`).
- Ne pas reposer sur une stack Python/Node lourde pour le traitement audio continu.

---

## 3. Contraintes Techniques

1. **Spotify API (règles 2026) :**
   - Compte Spotify Premium requis pour créer l'app développeur du propriétaire.
   - Mode Développement limité à 5 utilisateurs autorisés et sans `audio-features` / `recommendations` / `preview_url` : d'où le rôle purement *cerveau perso + lien de sortie* de Spotify.
   - `recently-played` plafonné à 50 titres → l'import JSON initial est obligatoire pour les 365 jours.
2. **Couverture des catalogues ouverts :**
   - Audius / Jamendo / FMA fournissent un streaming légal et gratuit via API, mais ne contiennent pas tout le catalogue mainstream de Spotify. La bibliothèque locale sur le serveur permet de compléter avec les morceaux exacts du propriétaire.
3. **Dépendance native DSP :**
   - L'ajustement de BPM sans changer la tonalité implique d'intégrer **Rubber Band** (`rubberband` via FFI/CLI) et **FFmpeg** (ou `symphonia` + `ffmpeg`) sur le serveur Linux distant, ainsi que `fpcalc` (Chromaprint) en optionnel pour l'identification de fichiers non tagués.

---

## 4. Approches Envisagées

1. **Lecteur Web interactif (2 platines Web Audio API dans le navigateur) :**
   - *Compromis :* réactif au skip, mais le mix n'existe pas côté serveur et ne constitue pas une vraie radio diffusable 24/7.
2. **Station « Live Stream » serveur distant en Rust *(Choisie)* :**
   - *Principe :* serveur Rust unique gérant l'ingestion Spotify, le profil horaire, l'identification multi-sources, le moteur DJ (loops, time-stretch, bass swap, mix harmonique) et la diffusion continue, avec une page web publique et un bouton **Open in Spotify**.
   - *Compromis :* pipeline audio plus ambitieux à construire (découpé en étapes progressives), mais ultra performant, vraie radio 24/7 et prête pour le futur DJ vocal.
3. **Pilote Spotify Connect pur *(Écartée)* :**
   - *Raison :* impossible de faire des loops, du beatmatching ou d'incruster une voix DJ sur Spotify.

---

## 5. Architecture & Modules (Rust)

- **Serveur Web & Temps réel (`axum` + `tokio`)** : sert l'UI statique, le flux audio continu, le flux SSE des métadonnées live, et les routes admin protégées.
- **Base de données (`SQLite` via `sqlx`)** : stocke l'historique Spotify (365j glissants), les profils horaires, le cache d'analyse audio (BPM, downbeats, tonalité, LUFS d'intro, meilleure bar de sortie), le mapping vers les URL Spotify, et l'historique de diffusion.
- **Module `spotify-sync`** : import JSON (`Streaming_History_Audio_*.json`) + polling périodique `recently-played` avec `refresh_token`.
- **Module `radio-brain`** : agrégation par tranche horaire, découverte via **ListenBrainz** / **Last.fm** (complétée par tags et artistes similaires / **cosine.club** si dispo), scoring compatible avec la **roue de Camelot**, évitement des répétitions récentes.
- **Module `audio-sources`** : `trait AudioSource` avec implémentations v1 :
  - `LocalLibrarySource` (dossier sur le serveur, FLAC/MP3/OGG/M4A)
  - `AudiusSource` (API REST ouverte Audius)
  - Résolution d'identité : `MusicBrainz` + `Odesli` (+ fallback `Chromaprint/AcoustID` pour fichiers non tagués et `Spotify Search` si configuré).
- **Module `audio-engine`** :
  - File d'anticipation (*lookahead queue*) préparant 2–3 morceaux à l'avance.
  - Analyseur audio (BPM, downbeats, tonalité Camelot, énergie/bande vocale, LUFS global et intro 8 bars).
  - Mixeur PCM + `rubberband` + EQ 3 bandes + echo-out/HPF fallback + slot voix DJ (v2, *ducking*) + soft-limiter.
  - Diffuseur continu (HLS `.m3u8` + segments AAC/TS ou stream HTTP continu).

---

## 6. Choix laissés au développeur (et décisions par défaut proposées)

- **Format de streaming continu :** HLS basse latence (`.m3u8` + segments AAC de 2–4s) pour une compatibilité maximale mobile/desktop/navigateur. *(Décision par défaut proposée)*
- **Authentification admin :** token Bearer / mot de passe en variable d'environnement pour protéger l'import JSON et l'OAuth Spotify du propriétaire. *(Décision par défaut proposée)*
- **Décodage / encodage audio :** `symphonia` (ou `ffmpeg`) pour le décodage PCM, `rubberband` pour le time-stretching, `ffmpeg` pour l'encodage du flux HLS et `fpcalc` (Chromaprint) pour le fingerprinting optionnel.
- **Schéma SQLite, cache disque et nettoyage automatique** des fichiers temporaires téléchargés depuis Audius.
- **Design visuel** de l'interface web minimaliste du lecteur radio.
- **Découpage progressif du moteur DJ** dans le plan d'implémentation (ex. d'abord crossfade + LUFS + HLS fonctionnel, puis beatgrid/loop intelligente, puis `rubberband` + bass swap + Camelot).

---

## 7. Hébergement & Déploiement

- **Serveur :** VM Linux **Google Cloud Compute Engine `e2-micro`** (2 vCPU partagés, 1 Go RAM + **2 Go de swap**), financée par les **\$10 USD/mois** de crédits Google Cloud inclus dans l'abonnement **Google AI Pro** (et/ou l'offre *Always Free* US `us-central1` / `us-east1` / `us-west1`). Upgrade possible en `e2-small` si besoin.
- **CDN & Protection :** **Cloudflare** (offre gratuite) placé devant la VM pour le HTTPS, le nom de domaine et la **mise en cache des segments HLS**, afin de minimiser la bande passante sortante facturée par Google Cloud.
- **Compilation hors VM :** le binaire Rust est compilé en local ou via **GitHub Actions** (jamais directement sur la `e2-micro` pour éviter de saturer la RAM), puis déployé sous forme de binaire ou d'image Docker avec `ffmpeg`, `rubberband-cli` et `libchromaprint-tools` (`fpcalc`).

