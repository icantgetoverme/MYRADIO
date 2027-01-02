# Guide de déploiement : GCP `e2-micro` + Cloudflare

Ce guide décrit le déploiement en production de `spotify-radio` sur une VM Google Cloud Compute Engine `e2-micro` placée derrière Cloudflare.

> **Important :** ne compilez **jamais** le projet Rust directement sur la VM `e2-micro` (2 vCPU partagés, 1 Go de RAM). L'image Docker est compilée hors serveur par GitHub Actions (`.github/workflows/build.yml`) et publiée sur GitHub Container Registry (`ghcr.io`). L'image d'exécution ne requiert ni Python ni Node.js et tourne sous un utilisateur non-root (`UID 10001`).

---

## 1. Créer la VM GCP Compute Engine `e2-micro`

L'offre **Always Free** de Google Cloud inclut une instance `e2-micro` (avec un disque persistant standard de 30 Go) dans l'une des trois régions américaines suivantes :

- `us-central1` (Iowa)
- `us-east1` (Caroline du Sud)
- `us-west1` (Oregon)

> **Crédits Google AI Pro :** si vous disposez d'un abonnement Google AI Pro incluant **10 $/mois de crédits GCP**, ceux-ci couvrent largement d'éventuels dépassements liés au trafic réseau sortant, à une adresse IP statique ou, si vous le souhaitez plus tard, à une instance légèrement plus grande (`e2-small`).

Exemple de création via `gcloud` :

```bash
gcloud compute instances create spotify-radio \
  --zone=us-central1-a \
  --machine-type=e2-micro \
  --image-family=ubuntu-2404-lts-amd64 \
  --image-project=ubuntu-os-cloud \
  --boot-disk-size=30GB \
  --boot-disk-type=pd-standard \
  --tags=http-server,https-server
```

Connectez-vous ensuite en SSH à la VM :

```bash
gcloud compute ssh spotify-radio --zone=us-central1-a
```

---

## 2. Créer et persister un fichier swap de 2 Go

Avec 1 Go de RAM physique, un fichier swap de 2 Go évite les arrêts brutaux (OOM killer) lors des pics d'encodage `ffmpeg` ou d'étirement temporel `rubberband`.

```bash
sudo fallocate -l 2G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile

# Persister le swap après redémarrage
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

# Réduire l'agressivité du swap (optionnel, recommandé sur SSD/pd-standard)
echo 'vm.swappiness=10' | sudo tee /etc/sysctl.d/99-swap.conf
sudo sysctl --system

# Vérification
free -h
swapon --show
```

---

## 3. Installer Docker, configurer `.env` et démarrer

### 3.1 Installer Docker Engine et le plugin Compose

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc

echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker "$USER"
```

Déconnectez-vous puis reconnectez-vous en SSH pour prendre en compte le groupe `docker`.

### 3.2 Préparer le répertoire, `.env` et les volumes

```bash
sudo mkdir -p /opt/spotify-radio
sudo chown "$USER:$USER" /opt/spotify-radio
cd /opt/spotify-radio
```

Copiez `docker-compose.yml` et `.env.example` dans `/opt/spotify-radio` (via `scp` ou `curl` depuis votre dépôt GitHub), puis :

```bash
cp .env.example .env
chmod 600 .env
```

> **Sécurité :** ne commitez **jamais** votre fichier `.env` ni aucun jeton ou clé API dans Git.

Éditez `.env` (`nano .env`) pour renseigner au minimum `ADMIN_TOKEN` (générable avec `openssl rand -hex 32`). Rappel des 16 variables prises en charge :

| Variable | Obligatoire | Défaut / Description |
| --- | --- | --- |
| `ADMIN_TOKEN` | **Oui** | Jeton Bearer protégeant `/admin/import-history`, `/admin/missing-tracks` et `/admin/spotify/login` |
| `BIND_ADDR` | Non | `0.0.0.0:8080` |
| `DATABASE_URL` | Non | `sqlite://data/radio.db?mode=rwc` |
| `LOCAL_MUSIC_DIR` | Non | `./music` (monté sur `/app/music` en lecture seule, auto-indexé) |
| `HLS_DIR` | Non | `./hls` (monté sur `/app/hls`) |
| `HLS_BITRATE` | Non | `320k` (débit AAC du flux HLS, de `64k` à `512k`) |
| `CACHE_DIR` | Non | `./cache` (monté sur `/app/cache`) |
| `CACHE_MAX_MB` | Non | `512` |
| `AUDIUS_TRENDING_ENABLED` | Non | `false` (mettre `true` pour auto-seeder le top mensuel Audius) |
| `AUDIUS_GENRES` | Non | `Hip-Hop/Rap,Electronic,Lo-Fi` (genres trending Audius si activé) |
| `JAMENDO_CLIENT_ID` | Non | Client ID Jamendo gratuit (catalogue Creative Commons FLAC / MP3 VBR) |
| `SPOTIFY_CLIENT_ID` | Non | Client ID Spotify pour le suivi `recently-played` |
| `SPOTIFY_CLIENT_SECRET` | Non | Client Secret Spotify |
| `SPOTIFY_REDIRECT_URI` | Non | Ex. `https://radio.votre-domaine.tld/admin/spotify/callback` |
| `LASTFM_API_KEY` | Non | Clé API Last.fm (découverte) |
| `ACOUSTID_API_KEY` | Non | Clé API AcoustID (`fpcalc`) |

Dans `docker-compose.yml`, remplacez `ghcr.io/OWNER/REPO:latest` par le chemin **en minuscules** de votre dépôt GitHub (par exemple `ghcr.io/mon-compte/spotify-radio:latest`).

Si le package GHCR est privé, authentifiez-vous avec un Personal Access Token disposant uniquement du scope `read:packages` :

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u VOTRE_UTILISATEUR_GITHUB --password-stdin
```

Créez les dossiers persistants et attribuez les droits d'écriture à l'utilisateur non-root du conteneur (`10001:10001`) :

```bash
mkdir -p data hls cache music
sudo chown -R 10001:10001 data hls cache
```

### 3.3 Télécharger l'image et lancer le service

```bash
docker compose pull
docker compose up -d
docker compose ps
docker compose logs -f
```

La rotation des logs Docker est préconfigurée dans `docker-compose.yml` (`10m` × 3 fichiers max) afin de ne jamais saturer le disque de la `e2-micro`.

Pour mettre à jour vers la dernière image publiée sur `main` :

```bash
cd /opt/spotify-radio
docker compose pull
docker compose up -d
```

---

## 4. Importer l'historique Spotify et lier OAuth

Chargez votre jeton d'administration dans le shell (sans le sauvegarder dans l'historique Git) :

```bash
read -rsp "ADMIN_TOKEN: " ADMIN_TOKEN && echo
```

### 4.1 Importer l'Extended Streaming History JSON

Téléchargez vos fichiers `Streaming_History_Audio_*.json` depuis les paramètres de confidentialité Spotify. L'endpoint `/admin/import-history` accepte un corps JSON jusqu'à **64 Mio** par requête (importez chaque fichier séparément s'il y en a plusieurs ; l'import est idempotent) :

```bash
curl -fS -X POST "https://radio.votre-domaine.tld/admin/import-history" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  --data-binary @Streaming_History_Audio_2024-2025.json
```

La réponse JSON indique le nombre de titres importés (`imported`), d'entrées non musicales ignorées (`skipped_non_music`) et de doublons (`duplicates`).

### 4.2 Lier le compte Spotify propriétaire (OAuth, optionnel)

1. Renseignez `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` et `SPOTIFY_REDIRECT_URI` (ex. `https://radio.votre-domaine.tld/admin/spotify/callback`) dans `.env`, puis redémarrez le conteneur (`docker compose up -d`).
2. Déclarez exactement la même URI de redirection dans le tableau de bord Spotify Developer.
3. `/admin/spotify/login` exige l'en-tête `Authorization: Bearer $ADMIN_TOKEN` et renvoie une redirection `302` contenant un `state` CSRF à usage unique (valide 10 minutes). Récupérez l'URL `Location` :

```bash
curl -i -sS \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  "https://radio.votre-domaine.tld/admin/spotify/login" | grep -i '^location:'
```

4. Ouvrez l'URL `https://accounts.spotify.com/authorize?...` retournée dans votre navigateur et autorisez l'application (`user-read-recently-played`). Spotify vous redirigera vers `/admin/spotify/callback`, qui enregistrera les jetons dans SQLite.

---

## 5. Configurer Cloudflare (DNS, SSL et Cache Rules)

### 5.1 DNS proxifié et SSL Full (strict)

1. Ajoutez un enregistrement DNS `A` (ex. `radio.votre-domaine.tld`) pointant vers l'IP publique de votre VM `e2-micro`, avec le **proxy Cloudflare activé** (nuage orange).
2. Dans **SSL/TLS → Overview**, sélectionnez **Full (strict)**.
3. L'application écoutant en HTTP sur le port `8080`, placez un reverse proxy léger (Caddy ou Nginx) en frontal HTTPS sur le port `443` avec un certificat **Cloudflare Origin CA** (ou Let's Encrypt) qui proxifie vers `http://127.0.0.1:8080`.
   - Pour le flux SSE `/api/events`, désactivez le buffering côté reverse proxy (ex. `proxy_buffering off;` sous Nginx ; l'application envoie déjà `X-Accel-Buffering: no` et `Cache-Control: no-cache`).
   - Restreignez le pare-feu GCP afin de n'exposer que `443` (et idéalement uniquement vers les plages IP Cloudflare), ou remplacez `${PORT:-8080}:8080` par `127.0.0.1:8080:8080` dans `docker-compose.yml` lorsque le reverse proxy tourne sur la même VM. En alternative, vous pouvez utiliser **Cloudflare Tunnel** (`cloudflared`) pointant vers `http://127.0.0.1:8080` pour n'ouvrir aucun port entrant sur la VM.

### 5.2 Cache Rules HLS, SSE et Admin

Par défaut, Cloudflare ne met pas en cache les extensions `.m3u8`, `.ts`, `.aac` ou `.m4s`. Dans **Caching → Cache Rules**, créez ces trois règles dans cet ordre afin d'absorber le trafic des auditeurs sur le CDN et de protéger la bande passante de la `e2-micro` :

1. **Bypass cache pour l'API temps réel et l'administration**
   - Expression :
     ```text
     (starts_with(http.request.uri.path, "/admin/")) or (http.request.uri.path eq "/api/events") or (http.request.uri.path eq "/api/now-playing")
     ```
   - Cache eligibility : **Bypass cache**

2. **TTL très court pour la playlist HLS en direct**
   - Expression :
     ```text
     http.request.uri.path eq "/stream/index.m3u8"
     ```
   - Cache eligibility : **Eligible for cache**
   - Edge TTL : **Ignore cache-control header → 1 seconde** (ou *Respect origin* ; le serveur renvoie déjà `public, max-age=1, s-maxage=1`)
   - Browser TTL : **Respect origin**

3. **Mise en cache des segments audio HLS**
   - Expression :
     ```text
     starts_with(http.request.uri.path, "/stream/") and (ends_with(http.request.uri.path, ".ts") or ends_with(http.request.uri.path, ".aac") or ends_with(http.request.uri.path, ".m4s"))
     ```
   - Cache eligibility : **Eligible for cache**
   - Edge TTL : **Respect origin** (le serveur renvoie `public, max-age=60, s-maxage=300, immutable`) ou forcez **5 minutes**
   - Browser TTL : **Respect origin**

---

## 6. Bibliothèque audio locale (`music/`) et source Audius

- **Audius fonctionne immédiatement sans aucune clé API** et sert de source audio par défaut dès le démarrage.
- Vous pouvez également déposer vos propres fichiers audio dans `/opt/spotify-radio/music/` (monté en lecture seule dans `/app/music:ro`). Formats pris en charge : **FLAC**, **MP3**, **OGG** et **M4A**.

Exemples de transfert depuis votre ordinateur :

```bash
# Avec rsync (recommandé pour les mises à jour incrémentales)
rsync -avz --progress ./ma-musique/ UTILISATEUR@IP_VM:/opt/spotify-radio/music/

# Ou avec scp
scp -r ./ma-musique/* UTILISATEUR@IP_VM:/opt/spotify-radio/music/
```

Assurez-vous que les fichiers transférés restent lisibles par l'utilisateur non-root du conteneur (`chmod -R a+rX /opt/spotify-radio/music`).
