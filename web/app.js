(() => {
  "use strict";

  const STREAM_URL = "/stream/index.m3u8";
  const NOW_PLAYING_URL = "/api/now-playing";
  const EVENTS_URL = "/api/events";
  const SPOTIFY_PREFIX = "https://open.spotify.com/";

  const audio = document.getElementById("radio-audio");
  const playBtn = document.getElementById("play-btn");
  const iconPlay = document.getElementById("icon-play");
  const iconPause = document.getElementById("icon-pause");
  const muteBtn = document.getElementById("mute-btn");
  const iconVol = document.getElementById("icon-vol");
  const iconMuted = document.getElementById("icon-muted");
  const volumeSlider = document.getElementById("volume-slider");
  const statusLine = document.getElementById("status-line");
  const liveBadge = document.getElementById("live-badge");
  const liveLabel = document.getElementById("live-label");

  const coverImg = document.getElementById("cover-img");
  const coverFallback = document.getElementById("cover-fallback");
  const trackTitle = document.getElementById("track-title");
  const trackArtist = document.getElementById("track-artist");
  const moodPill = document.getElementById("mood-pill");
  const bpmPill = document.getElementById("bpm-pill");
  const keyPill = document.getElementById("key-pill");
  const spotifyLink = document.getElementById("spotify-link");

  const MAX_MEDIA_ERROR_RECOVERIES = 3;

  let hls = null;
  let wantsPlayback = false;
  let retryTimer = null;
  let retryDelayMs = 2000;
  let mediaErrorRecoveries = 0;
  let receivedSseEvent = false;
  let lastValidVolume = 0.85;
  let eventSource = null;

  audio.volume = lastValidVolume;

  function setStatus(text) {
    statusLine.textContent = text;
  }

  function setLiveState(connected) {
    if (connected) {
      liveBadge.classList.remove("is-reconnecting");
      liveLabel.textContent = "EN DIRECT";
    } else {
      liveBadge.classList.add("is-reconnecting");
      liveLabel.textContent = "RECONNEXION…";
    }
  }

  function safeSpotifyUrl(raw) {
    if (typeof raw !== "string" || !raw.startsWith(SPOTIFY_PREFIX)) {
      return null;
    }
    try {
      const parsed = new URL(raw);
      if (parsed.origin !== "https://open.spotify.com") {
        return null;
      }
      return parsed.href;
    } catch {
      return null;
    }
  }

  function safeCoverUrl(raw) {
    if (typeof raw !== "string" || raw.trim() === "") {
      return null;
    }
    try {
      const parsed = new URL(raw);
      if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
        return null;
      }
      return parsed.href;
    } catch {
      return null;
    }
  }

  function showFallbackCover() {
    coverImg.hidden = true;
    coverImg.removeAttribute("src");
    coverFallback.hidden = false;
  }

  coverImg.addEventListener("error", showFallbackCover);

  function renderTrack(data) {
    if (!data || typeof data !== "object") {
      trackTitle.textContent = "En attente du flux…";
      trackArtist.textContent = "Démarrage de la diffusion";
      moodPill.hidden = true;
      bpmPill.hidden = true;
      keyPill.hidden = true;
      spotifyLink.hidden = true;
      spotifyLink.removeAttribute("href");
      showFallbackCover();
      return;
    }

    trackTitle.textContent = typeof data.title === "string" && data.title.trim()
      ? data.title
      : "Sans titre";
    trackArtist.textContent = typeof data.artist === "string" && data.artist.trim()
      ? data.artist
      : "Artiste inconnu";

    if (typeof data.mood === "string" && data.mood.trim()) {
      moodPill.textContent = data.mood.trim();
      moodPill.hidden = false;
    } else {
      moodPill.hidden = true;
    }

    if (typeof data.bpm === "number" && Number.isFinite(data.bpm) && data.bpm > 0) {
      bpmPill.textContent = `${Math.round(data.bpm)} BPM`;
      bpmPill.hidden = false;
    } else {
      bpmPill.hidden = true;
    }

    if (typeof data.key_camelot === "string" && data.key_camelot.trim()) {
      keyPill.textContent = data.key_camelot.trim();
      keyPill.hidden = false;
    } else {
      keyPill.hidden = true;
    }

    const cover = safeCoverUrl(data.cover_url);
    if (cover) {
      if (coverImg.getAttribute("src") !== cover) {
        coverImg.src = cover;
      }
      coverImg.alt = `Pochette de ${trackTitle.textContent}`;
      coverImg.hidden = false;
      coverFallback.hidden = true;
    } else {
      showFallbackCover();
    }

    const spotifyHref = safeSpotifyUrl(data.spotify_url);
    if (spotifyHref) {
      spotifyLink.href = spotifyHref;
      spotifyLink.hidden = false;
    } else {
      spotifyLink.hidden = true;
      spotifyLink.removeAttribute("href");
    }
  }

  function updatePlayIcons(playing) {
    iconPlay.hidden = playing;
    iconPause.hidden = !playing;
    playBtn.setAttribute("aria-pressed", String(playing));
    playBtn.setAttribute("aria-label", playing ? "Mettre en pause" : "Lancer la lecture");
  }

  function updateMuteIcons() {
    const muted = audio.muted || audio.volume === 0;
    iconVol.hidden = muted;
    iconMuted.hidden = !muted;
    muteBtn.setAttribute("aria-pressed", String(muted));
    muteBtn.setAttribute("aria-label", muted ? "Rétablir le son" : "Couper le son");
  }

  function clearRetry() {
    if (retryTimer !== null) {
      window.clearTimeout(retryTimer);
      retryTimer = null;
    }
  }

  function destroyHls() {
    if (hls) {
      hls.destroy();
      hls = null;
    }
  }

  function scheduleStreamRetry() {
    if (!wantsPlayback) {
      return;
    }
    clearRetry();
    setStatus("Flux en attente… nouvelle tentative");
    retryTimer = window.setTimeout(() => {
      retryTimer = null;
      if (wantsPlayback) {
        attachAndPlay();
      }
    }, retryDelayMs);
    retryDelayMs = Math.min(retryDelayMs + 1500, 6000);
  }

  function attachAndPlay() {
    clearRetry();
    destroyHls();
    setStatus("Connexion au flux…");

    if (window.Hls && window.Hls.isSupported()) {
      hls = new window.Hls({
        enableWorker: true,
        lowLatencyMode: false,
        liveSyncDurationCount: 3,
        maxBufferLength: 30,
      });

      hls.on(window.Hls.Events.MANIFEST_PARSED, () => {
        retryDelayMs = 2000;
        mediaErrorRecoveries = 0;
        if (!wantsPlayback) {
          return;
        }
        audio.play()
          .then(() => {
            updatePlayIcons(true);
            setStatus("Lecture en direct");
          })
          .catch(() => {
            wantsPlayback = false;
            updatePlayIcons(false);
            setStatus("Cliquez sur lecture pour démarrer");
          });
      });

      if (window.Hls.Events.FRAG_BUFFERED) {
        hls.on(window.Hls.Events.FRAG_BUFFERED, () => {
          mediaErrorRecoveries = 0;
        });
      }

      hls.on(window.Hls.Events.ERROR, (_event, detail) => {
        if (!detail || !detail.fatal) {
          return;
        }
        if (detail.type === window.Hls.ErrorTypes.MEDIA_ERROR) {
          if (mediaErrorRecoveries < MAX_MEDIA_ERROR_RECOVERIES) {
            mediaErrorRecoveries += 1;
            hls.recoverMediaError();
            return;
          }
        }
        destroyHls();
        updatePlayIcons(wantsPlayback);
        scheduleStreamRetry();
      });

      hls.loadSource(STREAM_URL);
      hls.attachMedia(audio);
      return;
    }

    if (audio.canPlayType("application/vnd.apple.mpegurl")) {
      audio.src = STREAM_URL;
      audio.load();
      audio.play()
        .then(() => {
          retryDelayMs = 2000;
          updatePlayIcons(true);
          setStatus("Lecture en direct");
        })
        .catch(() => {
          updatePlayIcons(wantsPlayback);
          scheduleStreamRetry();
        });
      return;
    }

    wantsPlayback = false;
    updatePlayIcons(false);
    setStatus("HLS non pris en charge par ce navigateur");
  }

  function pauseStream() {
    wantsPlayback = false;
    mediaErrorRecoveries = 0;
    clearRetry();
    destroyHls();
    audio.pause();
    audio.removeAttribute("src");
    audio.load();
    updatePlayIcons(false);
    setStatus("En pause");
  }

  playBtn.addEventListener("click", () => {
    if (wantsPlayback) {
      pauseStream();
    } else {
      wantsPlayback = true;
      updatePlayIcons(true);
      attachAndPlay();
    }
  });

  volumeSlider.addEventListener("input", () => {
    const value = Number.parseFloat(volumeSlider.value);
    if (!Number.isFinite(value)) {
      return;
    }
    audio.volume = Math.max(0, Math.min(1, value));
    if (audio.volume > 0) {
      lastValidVolume = audio.volume;
      audio.muted = false;
    }
    updateMuteIcons();
  });

  muteBtn.addEventListener("click", () => {
    if (audio.muted || audio.volume === 0) {
      audio.muted = false;
      audio.volume = lastValidVolume > 0 ? lastValidVolume : 0.85;
      volumeSlider.value = String(audio.volume);
    } else {
      lastValidVolume = audio.volume;
      audio.muted = true;
    }
    updateMuteIcons();
  });

  audio.addEventListener("playing", () => {
    if (wantsPlayback) {
      retryDelayMs = 2000;
      updatePlayIcons(true);
      setStatus("Lecture en direct");
    }
  });

  audio.addEventListener("error", () => {
    if (wantsPlayback && !hls) {
      updatePlayIcons(true);
      scheduleStreamRetry();
    }
  });

  async function fetchInitialNowPlaying() {
    try {
      const response = await fetch(NOW_PLAYING_URL, { cache: "no-store" });
      if (!response.ok || receivedSseEvent) {
        return;
      }
      const data = await response.json();
      if (receivedSseEvent) {
        return;
      }
      renderTrack(data);
    } catch {
      // SSE reconnect will keep trying silently.
    }
  }

  function connectEvents() {
    if (eventSource) {
      eventSource.close();
    }
    eventSource = new EventSource(EVENTS_URL);

    eventSource.onopen = () => {
      setLiveState(true);
    };

    eventSource.onmessage = (event) => {
      setLiveState(true);
      try {
        const data = JSON.parse(event.data);
        receivedSseEvent = true;
        renderTrack(data);
      } catch {
        // Ignore malformed payloads.
      }
    };

    eventSource.onerror = () => {
      setLiveState(false);
    };
  }

  updatePlayIcons(false);
  updateMuteIcons();
  fetchInitialNowPlaying();
  connectEvents();
})();
