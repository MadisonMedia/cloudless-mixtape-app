package de.madisonmedia.cloudless.mixtape.dev

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ServiceInfo
import android.media.AudioAttributes
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.provider.Settings
import android.util.Log
import android.net.Uri
import androidx.core.app.NotificationCompat
import androidx.media3.common.DeviceInfo
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.SimpleBasePlayer
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.MediaSession
import androidx.media3.session.MediaSession.MediaItemsWithStartPosition
import androidx.media3.session.MediaSessionService
import androidx.media3.session.MediaStyleNotificationHelper
import org.json.JSONArray
import com.google.common.util.concurrent.Futures
import com.google.common.util.concurrent.ListenableFuture
import org.json.JSONObject

/**
 * Hosts the Rust core and exposes it to the system as a media session (notification, lock
 * screen, Bluetooth). Audio is produced by the core; the player below only mirrors its state.
 */
@UnstableApi
class PlaybackService : MediaSessionService() {
  private var session: MediaSession? = null
  private var player: CorePlayer? = null

  override fun onCreate() {
    super.onCreate()
    System.loadLibrary("mixtape_app_lib")
    // The phone's own name (Settings, About phone), as Music Assistant shows the player.
    val deviceName = Settings.Global.getString(contentResolver, Settings.Global.DEVICE_NAME)
      ?.takeIf { it.isNotBlank() } ?: Build.MODEL
    val name = "$deviceName (Mixtape App)"
    // Also without the app: a media button can start the service after the process ended.
    if (!nativeStart(applicationContext, filesDir.absolutePath, name, Build.MODEL)) {
      note("error: " + "core did not start")
    }
    nativeSetVolume(deviceVolume())
    watchNetwork()
    main.post(remotePoll)
    registerReceiver(noisyReceiver, IntentFilter(AudioManager.ACTION_AUDIO_BECOMING_NOISY))
    // After a pause the service stays in the foreground this long, so the phone stays ready as
    // a speaker (goal 12). The card's setting follows with the first status (onStatus). Then
    // Media3 lets go and Android may end the service; the core disconnects with it (onDestroy).
    setForegroundServiceTimeoutMs(PAUSE_KEEP_MS)
    val p = CorePlayer(Looper.getMainLooper(), ::onPlayingChanged, ::onStatus, ::onPlayPressed)
    player = p
    session = MediaSession.Builder(this, p)
      .setCallback(object : MediaSession.Callback {
        // A media button after the process ended, or the media controls after a restart of
        // the phone: the phone's queue in Music Assistant goes on where it stopped.
        override fun onPlaybackResumption(
          mediaSession: MediaSession,
          controller: MediaSession.ControllerInfo,
          isForPlayback: Boolean,
        ): ListenableFuture<MediaItemsWithStartPosition> {
          note("playback resumption (for playback: $isForPlayback)")
          return Futures.immediateFuture(MediaItemsWithStartPosition(listOf(p.currentItem()), 0, 0))
        }
      })
      .build()
      // Media3 shows the media controls (notification, lock screen) only for sessions added to
      // the service. That happens by itself when a controller binds; playback started from
      // Music Assistant never binds anything, so add the session right away.
      .also { addSession(it) }
  }

  // --- Volume ------------------------------------------------------------------------------
  // Music Assistant's volume for this phone is the media volume, not a gain on top of it.
  private var lastVolumeSeq = -1L
  private var reportedVolume = -1

  private fun audioManager() = getSystemService(AudioManager::class.java)

  private var pauseMinutes = -1

  private fun deviceVolume(): Int {
    val am = audioManager()
    val max = am.getStreamMaxVolume(AudioManager.STREAM_MUSIC).coerceAtLeast(1)
    return Math.round(am.getStreamVolume(AudioManager.STREAM_MUSIC) * 100f / max)
  }

  private fun onStatus(status: JSONObject) {
    // The card's setting for how long the phone stays connected after a pause (0: always).
    val pause = status.optInt("pause_minutes", -1)
    if (pause >= 0 && pause != pauseMinutes) {
      pauseMinutes = pause
      setForegroundServiceTimeoutMs(if (pause == 0) PAUSE_KEEP_ALWAYS_MS else pause * 60 * 1000L)
      note("connection after a pause: " + if (pause == 0) "always" else "$pause minutes")
    }
    val seq = status.optLong("volume_seq", 0)
    if (lastVolumeSeq >= 0 && seq != lastVolumeSeq) {
      // Music Assistant set a volume: the phone follows.
      val am = audioManager()
      val max = am.getStreamMaxVolume(AudioManager.STREAM_MUSIC)
      val index = Math.round(status.optInt("volume", 0) * max / 100f)
      if (index != am.getStreamVolume(AudioManager.STREAM_MUSIC)) {
        note("volume from Music Assistant: index $index of $max")
        am.setStreamVolume(AudioManager.STREAM_MUSIC, index, 0)
      }
      reportedVolume = deviceVolume()
    }
    lastVolumeSeq = seq
    // The phone's own changes (keys, another output such as headphones) go to Music Assistant.
    val volume = deviceVolume()
    if (volume != reportedVolume) {
      reportedVolume = volume
      nativeSetVolume(volume)
    }
  }

  // --- Network -----------------------------------------------------------------------------
  // A connection bound to a network that went away can hang silently; tell the core to
  // reconnect whenever the default network changes (e.g. Wi-Fi off, mobile data takes over).
  private var networkCallback: ConnectivityManager.NetworkCallback? = null

  private fun watchNetwork() {
    val cm = getSystemService(ConnectivityManager::class.java)
    val callback = object : ConnectivityManager.NetworkCallback() {
      private var current: Network? = null
      private var initialized = false
      override fun onAvailable(network: Network) {
        val previous = current
        current = network
        // The first callback reports the network at registration; after that, any new
        // default network (also after a loss, e.g. mobile data after Wi-Fi) counts.
        if (initialized && previous != network) {
          note("default network changed")
          nativeNetworkChanged()
        }
        initialized = true
      }
      override fun onLost(network: Network) {
        if (network == current) {
          note("default network lost")
          current = null
          nativeNetworkChanged()
        }
      }
    }
    cm.registerDefaultNetworkCallback(callback)
    networkCallback = callback
  }

  // --- Interruptions ----------------------------------------------------------------------
  // Alone the phone pauses its queue in Music Assistant; in a group only the phone goes quiet
  // and the others play on. A short interruption (call) resumes afterwards, a lasting one
  // (another music app, headphones unplugged) does not. Announcements only duck (by the system).
  private var focusRequest: AudioFocusRequest? = null
  private var destroyed = false
  private var playing = false
  /** Paused in Music Assistant for a short interruption: play again when it ends. */
  private var resumeOnGain = false
  /** Quiet only on this phone because of an interruption while in a group. */
  private var silenced = false
  /** The silence ends by itself when the interruption ends. */
  private var unsilenceOnGain = false
  /** Counts interruptions, so a late answer about the group does not act on an old one. */
  private var interruption = 0
  private val main = Handler(Looper.getMainLooper())

  private val focusListener = AudioManager.OnAudioFocusChangeListener { change ->
    if (destroyed) return@OnAudioFocusChangeListener
    note("audio focus change $change")
    when (change) {
      AudioManager.AUDIOFOCUS_LOSS -> interrupt("audio focus lost", transient = false)
      AudioManager.AUDIOFOCUS_LOSS_TRANSIENT -> interrupt("audio focus lost for a moment", transient = true)
      AudioManager.AUDIOFOCUS_GAIN -> {
        if (resumeOnGain) {
          note("audio focus back, playing again")
          resumeOnGain = false
          // Back before the pause arrived: nothing else would end the silence of interrupt().
          nativeLocalMute(false)
          nativeCommand(0)
        }
        if (silenced && unsilenceOnGain) {
          note("audio focus back, sound on again")
          unsilence()
        }
      }
    }
  }

  private val noisyReceiver = object : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
      note("audio becoming noisy (playing $playing, quiet $silenced)")
      if (intent.action == AudioManager.ACTION_AUDIO_BECOMING_NOISY && playing && !silenced) {
        interrupt("headphones gone", transient = false)
      }
    }
  }

  /** Quiet at once, then ask Mixtape whether the phone plays alone or with others. */
  private fun interrupt(reason: String, transient: Boolean) {
    if (!playing || silenced) return
    val id = ++interruption
    if (player?.isLocal() == true) {
      // Playing its own queue from the Vorrat: the phone plays alone, also without a network,
      // where asking about the group fails and the music would run on unheard.
      note("$reason, playing locally: pausing")
      resumeOnGain = transient
      nativeCommand(1)
      player?.refresh()
      return
    }
    note("$reason: quiet, asking about the group")
    nativeLocalMute(true)
    silenced = true
    unsilenceOnGain = transient
    Thread {
      val grouped = nativeGrouped()
      main.post {
        if (destroyed || id != interruption || !silenced) return@post
        if (grouped == 0) {
          note("$reason, playing alone: pausing")
          silenced = false
          resumeOnGain = transient
          nativeCommand(1)
          // The sound comes back on once the pause arrived (see onPlayingChanged).
        } else {
          // In a group, or unknown: never stop the others.
          note("$reason, ${if (grouped == 1) "in a group" else "group unknown"}: only this phone is quiet")
        }
        player?.refresh()
      }
    }.start()
    player?.refresh()
  }

  private fun unsilence() {
    silenced = false
    unsilenceOnGain = false
    nativeLocalMute(false)
    player?.refresh()
  }

  /** Play pressed on the phone (notification, headphones, car) while the phone was quiet. */
  private fun onPlayPressed(): Boolean {
    if (!silenced) return false
    note("play pressed while quiet: sound on again")
    unsilence()
    requestFocus()
    return true
  }

  private fun requestFocus() {
    val request = focusRequest ?: AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN)
      .setAudioAttributes(
        AudioAttributes.Builder()
          .setUsage(AudioAttributes.USAGE_MEDIA)
          .setContentType(AudioAttributes.CONTENT_TYPE_MUSIC)
          .build()
      )
      .setWillPauseWhenDucked(false)
      .setOnAudioFocusChangeListener(focusListener)
      .build()
      .also { focusRequest = it }
    val result = audioManager().requestAudioFocus(request)
    note("audio focus request: $result")
  }

  private fun onPlayingChanged(playing: Boolean) {
    note(if (playing) "playing" else "not playing")
    this.playing = playing
    // the other speakers change between remote and local playback (see RemotePlayer.getState)
    remotes.values.forEach { it.refresh() }
    if (playing) {
      resumeOnGain = false
      requestFocus()
    } else {
      // Stopped (by anyone): a silence of this phone has no more reason.
      if (silenced) unsilence()
      nativeLocalMute(false)
      if (!resumeOnGain) focusRequest?.let { audioManager().abandonAudioFocusRequest(it) }
    }
  }

  // --- Other speakers ------------------------------------------------------------------------
  // Every speaker that plays elsewhere in the house gets media controls of its own (goal 11).
  // Not through Media3's service notification, which knows only one: each has its own session
  // and notification; Android builds the buttons from the session.
  private val remotes = mutableMapOf<String, Remote>()

  private val remotePoll = object : Runnable {
    override fun run() {
      if (destroyed) return
      try {
        updateRemotes(JSONArray(nativeRemotes()))
      } catch (e: Exception) {
        note("warning: " + "remotes: $e")
      }
      main.postDelayed(this, 1000)
    }
  }

  private fun updateRemotes(list: JSONArray) {
    val now = System.currentTimeMillis()
    val seen = mutableSetOf<String>()
    for (i in 0 until list.length()) {
      val info = list.getJSONObject(i)
      val id = info.getString("entity_id")
      seen += id
      val remote = remotes.getOrPut(id) { Remote(id) }
      remote.update(info, now)
    }
    val gone = remotes.filter { (id, remote) -> id !in seen || remote.pausedTooLong(now) }
    for ((id, remote) in gone) {
      remote.release()
      remotes.remove(id)
    }
  }

  private fun openApp(entityId: String?, requestCode: Int): PendingIntent {
    val intent = Intent(this, MainActivity::class.java)
      .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_SINGLE_TOP)
    if (entityId != null) intent.putExtra(EXTRA_CONTROL, entityId)
    return PendingIntent.getActivity(this, requestCode, intent, PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT)
  }

  private inner class Remote(val entityId: String) {
    private val notificationId = REMOTE_NOTIFICATION_BASE + (entityId.hashCode() and 0xffff)
    private val player = RemotePlayer(entityId)
    private val session = MediaSession.Builder(this@PlaybackService, player)
      .setId("remote:$entityId")
      .setSessionActivity(openApp(entityId, notificationId))
      .build()
    private var pausedSince: Long? = null
    private var shown = ""

    fun update(info: JSONObject, now: Long) {
      player.info = info
      player.refresh()
      val playing = info.optBoolean("playing")
      pausedSince = if (playing) null else (pausedSince ?: now)
      val key = listOf(playing, info.optString("title"), info.optString("speaker"), info.optString("profile")).joinToString("|")
      if (key != shown) {
        shown = key
        post(info, playing)
      }
    }

    fun refresh() = player.refresh()

    fun pausedTooLong(now: Long) = pausedSince?.let { now - it > REMOTE_PAUSE_KEEP_MS } ?: false

    private fun post(info: JSONObject, playing: Boolean) {
      val manager = getSystemService(NotificationManager::class.java)
      if (manager.getNotificationChannel(REMOTE_CHANNEL_ID) == null) {
        manager.createNotificationChannel(
          NotificationChannel(REMOTE_CHANNEL_ID, "Andere Lautsprecher", NotificationManager.IMPORTANCE_LOW)
        )
      }
      val notification = NotificationCompat.Builder(this@PlaybackService, REMOTE_CHANNEL_ID)
        .setSmallIcon(androidx.media3.session.R.drawable.media3_notification_small_icon)
        .setContentTitle(info.optString("title").ifEmpty { player.line() })
        .setContentText(player.artistLine())
        .setSubText(player.line())
        .setStyle(MediaStyleNotificationHelper.MediaStyle(session))
        .setContentIntent(openApp(entityId, notificationId))
        .setOngoing(playing)
        .setSilent(true)
        .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
        .setCategory(NotificationCompat.CATEGORY_TRANSPORT)
        .build()
      manager.notify(notificationId, notification)
    }

    fun release() {
      getSystemService(NotificationManager::class.java).cancel(notificationId)
      session.release()
      player.release()
    }
  }

  /** A speaker elsewhere, as Home Assistant reports it; commands go back through Home Assistant. */
  private inner class RemotePlayer(private val entityId: String) : SimpleBasePlayer(Looper.getMainLooper()) {
    var info = JSONObject()

    fun refresh() = invalidateState()

    private fun str(key: String): String? = if (info.isNull(key)) null else info.optString(key).ifEmpty { null }

    /** "Wohnzimmer + Küche · Anna": where it plays, and for whom if not for oneself. */
    fun line(): String = listOfNotNull(str("speaker"), str("profile")).joinToString(" · ")

    fun artistLine(): String = listOfNotNull(str("artist"), line()).joinToString(" · ")

    override fun getState(): State {
      val title = str("title") ?: line()
      val metadata = MediaMetadata.Builder()
        .setTitle(title)
        .setArtist(artistLine())
        .setAlbumTitle(str("album"))
        .setArtworkUri(str("picture")?.let(Uri::parse))
        .build()
      val durationS = info.optDouble("duration", 0.0)
      val item = MediaItemData.Builder("$entityId|$title")
        .setMediaItem(MediaItem.Builder().setMediaId("$entityId|$title").setMediaMetadata(metadata).build())
        .setMediaMetadata(metadata)
        .setDurationUs(if (durationS > 0) (durationS * 1_000_000).toLong() else androidx.media3.common.C.TIME_UNSET)
        .build()
      val playing = info.optBoolean("playing")
      val commands = Player.Commands.Builder()
        .addAll(
          Player.COMMAND_PLAY_PAUSE,
          Player.COMMAND_GET_CURRENT_MEDIA_ITEM,
          Player.COMMAND_GET_METADATA,
          Player.COMMAND_GET_TIMELINE,
          Player.COMMAND_SEEK_TO_NEXT,
          Player.COMMAND_SEEK_TO_PREVIOUS,
        )
        .apply {
          if (!this@PlaybackService.playing) {
            addAll(
              Player.COMMAND_GET_DEVICE_VOLUME,
              Player.COMMAND_SET_DEVICE_VOLUME_WITH_FLAGS,
              Player.COMMAND_ADJUST_DEVICE_VOLUME_WITH_FLAGS,
            )
          }
        }
        .build()
      return State.Builder()
        .setAvailableCommands(commands)
        .setPlaylist(listOf(item))
        .setPlaybackState(Player.STATE_READY)
        .setPlayWhenReady(playing, Player.PLAY_WHEN_READY_CHANGE_REASON_REMOTE)
        .setContentPositionMs(positionMs(playing))
        // A speaker in the house: Android offers its volume in the output switcher. Not
        // while this phone plays itself: a remote session hides every local session of the
        // app in Android's media controls, the phone's own included.
        .setDeviceInfo(
          if (this@PlaybackService.playing) DeviceInfo.UNKNOWN
          else DeviceInfo.Builder(DeviceInfo.PLAYBACK_TYPE_REMOTE).setMinVolume(0).setMaxVolume(100).build()
        )
        .setDeviceVolume(Math.round(info.optDouble("volume", 0.0) * 100).toInt())
        .build()
    }

    /** Where the song stands now: the reported position, moved on by the time since. */
    private fun positionMs(playing: Boolean): Long {
      val position = info.optDouble("position", Double.NaN)
      if (position.isNaN()) return 0
      var ms = (position * 1000).toLong()
      val at = str("position_at")
      if (playing && at != null) {
        try {
          ms += System.currentTimeMillis() - java.time.OffsetDateTime.parse(at).toInstant().toEpochMilli()
        } catch (e: Exception) {}
      }
      val durationMs = (info.optDouble("duration", 0.0) * 1000).toLong()
      return if (durationMs > 0) ms.coerceIn(0, durationMs) else ms.coerceAtLeast(0)
    }

    override fun handleSetPlayWhenReady(playWhenReady: Boolean): ListenableFuture<*> {
      nativeRemoteCommand(entityId, if (playWhenReady) "play" else "pause", 0.0)
      return Futures.immediateVoidFuture()
    }

    override fun handleSeek(mediaItemIndex: Int, positionMs: Long, seekCommand: Int): ListenableFuture<*> {
      when (seekCommand) {
        Player.COMMAND_SEEK_TO_NEXT, Player.COMMAND_SEEK_TO_NEXT_MEDIA_ITEM -> nativeRemoteCommand(entityId, "next", 0.0)
        Player.COMMAND_SEEK_TO_PREVIOUS, Player.COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM -> nativeRemoteCommand(entityId, "previous", 0.0)
      }
      return Futures.immediateVoidFuture()
    }

    override fun handleSetDeviceVolume(deviceVolume: Int, flags: Int): ListenableFuture<*> {
      nativeRemoteCommand(entityId, "volume", deviceVolume / 100.0)
      return Futures.immediateVoidFuture()
    }

    override fun handleIncreaseDeviceVolume(flags: Int): ListenableFuture<*> =
      handleSetDeviceVolume((deviceVolume + 5).coerceAtMost(100), flags)

    override fun handleDecreaseDeviceVolume(flags: Int): ListenableFuture<*> =
      handleSetDeviceVolume((deviceVolume - 5).coerceAtLeast(0), flags)
  }

  override fun onGetSession(controllerInfo: MediaSession.ControllerInfo): MediaSession? = session

  override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
    super.onStartCommand(intent, flags, startId)
    ensureForeground()
    // Not sticky: Android would restart it without a reason to play.
    return START_NOT_STICKY
  }

  /**
   * Go to the foreground right away. Playback is usually started from Music Assistant, not
   * through this session, so Media3 would never promote the service by itself and Android
   * stops it once the app is idle. Media3's notification later replaces this placeholder
   * (same id and channel).
   */
  private fun ensureForeground() {
    val manager = getSystemService(NotificationManager::class.java)
    if (manager.getNotificationChannel(CHANNEL_ID) == null) {
      manager.createNotificationChannel(
        NotificationChannel(CHANNEL_ID, "Wiedergabe", NotificationManager.IMPORTANCE_LOW)
      )
    }
    // Media3 starts the service again whenever it shows or updates the media controls, and the
    // app on every opening. Already in the foreground, nothing is due: a placeholder would
    // only cover Media3's notification (no lock screen controls).
    if (Build.VERSION.SDK_INT >= 29 && foregroundServiceType != 0) return
    val notification = Notification.Builder(this, CHANNEL_ID)
      .setSmallIcon(R.drawable.ic_notification)
      .setContentTitle("Mixtape Dev")
      .setContentText("Verbunden mit Music Assistant")
      .setOngoing(true)
      .build()
    try {
      if (Build.VERSION.SDK_INT >= 29) {
        startForeground(NOTIFICATION_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PLAYBACK)
      } else {
        startForeground(NOTIFICATION_ID, notification)
      }
    } catch (e: Exception) {
      note("error: " + "startForeground failed: $e")
    }
  }


  // Media3 stops the service when the app is swiped away; we keep playing (goal 12).
  override fun onTaskRemoved(rootIntent: Intent?) {
    note("task removed, service keeps running")
  }

  override fun onDestroy() {
    note("service destroyed")
    destroyed = true
    // The core outlives the service: a silence left behind would keep the next one quiet.
    nativeLocalMute(false)
    try { unregisterReceiver(noisyReceiver) } catch (e: Exception) {}
    focusRequest?.let { getSystemService(AudioManager::class.java).abandonAudioFocusRequest(it) }
    focusRequest = null
    networkCallback?.let { getSystemService(ConnectivityManager::class.java).unregisterNetworkCallback(it) }
    networkCallback = null
    main.removeCallbacks(remotePoll)
    remotes.values.forEach { it.release() }
    remotes.clear()
    player?.stopPolling()
    // Without the service Android cuts the network and freezes the process: the core lets go
    // of its connection and buffer instead of sounding stale audio when the app comes back.
    nativeStop()
    session?.release()
    player?.release()
    session = null
    player = null
    super.onDestroy()
  }

  /** Mirrors the core's status; commands go back to the core. */
  private inner class CorePlayer(
    looper: Looper,
    private val onPlayingChanged: (Boolean) -> Unit,
    private val onStatus: (JSONObject) -> Unit,
    private val onPlayPressed: () -> Boolean,
  ) : SimpleBasePlayer(looper) {
    private val handler = Handler(looper)
    private var status = JSONObject()
    private var polling = true
    private var wasPlaying = false

    private val poll = object : Runnable {
      override fun run() {
        if (!polling) return
        try {
          status = JSONObject(nativeStatus())
          val playing = status.optBoolean("playing", false)
          if (playing != wasPlaying) {
            wasPlaying = playing
            onPlayingChanged(playing)
          }
          onStatus(status)
          invalidateState()
        } catch (e: Exception) {
          note("warning: " + "status: $e")
        }
        handler.postDelayed(this, 500)
      }
    }

    init {
      handler.post(poll)
    }

    fun refresh() = invalidateState()

    /** The phone plays its queue itself, from the Vorrat (alone). */
    fun isLocal(): Boolean = status.optBoolean("local", false)

    fun currentItem(): MediaItem = MediaItem.Builder()
      .setMediaId("mixtape")
      .setMediaMetadata(MediaMetadata.Builder().setTitle(str("title") ?: "Mixtape").setArtist(str("artist")).build())
      .build()

    fun stopPolling() {
      polling = false
      handler.removeCallbacks(poll)
    }

    private fun str(key: String): String? =
      if (status.isNull(key)) null else status.optString(key)

    override fun getState(): State {
      val connected = status.optBoolean("connected", false)
      val playing = status.optBoolean("playing", false)
      val title = str("title") ?: if (connected) "Mixtape Dev" else "Mixtape Dev – nicht verbunden"
      val artist = str("artist") ?: (str("server") ?: "")
      val metadata = MediaMetadata.Builder()
        .setTitle(title)
        .setArtist(artist)
        .setAlbumTitle(str("album"))
        .setArtworkUri(str("artwork_url")?.let(Uri::parse))
        .build()
      val durationMs = status.optLong("duration_ms", 0)
      val item = MediaItemData.Builder("$title|$artist")
        .setMediaItem(MediaItem.Builder().setMediaId("$title|$artist").setMediaMetadata(metadata).build())
        .setMediaMetadata(metadata)
        .setDurationUs(if (durationMs > 0) durationMs * 1000 else androidx.media3.common.C.TIME_UNSET)
        .build()
      val commands = Player.Commands.Builder()
        .addAll(
          Player.COMMAND_PLAY_PAUSE,
          Player.COMMAND_GET_CURRENT_MEDIA_ITEM,
          Player.COMMAND_GET_METADATA,
          Player.COMMAND_GET_TIMELINE,
          Player.COMMAND_SEEK_TO_NEXT,
          Player.COMMAND_SEEK_TO_PREVIOUS,
          // For the resumption after the process ended: Media3 hands over items and prepares.
          Player.COMMAND_SET_MEDIA_ITEM,
          Player.COMMAND_CHANGE_MEDIA_ITEMS,
          Player.COMMAND_PREPARE,
        )
        .build()
      return State.Builder()
        .setAvailableCommands(commands)
        .setPlaylist(listOf(item))
        .setPlaybackState(Player.STATE_READY)
        // Quiet on this phone while the group plays on: shown as paused, play brings the sound back.
        .setPlayWhenReady(playing && !silenced, Player.PLAY_WHEN_READY_CHANGE_REASON_REMOTE)
        .setContentPositionMs(status.optLong("position_ms", 0))
        .build()
    }

    override fun handleSetPlayWhenReady(playWhenReady: Boolean): ListenableFuture<*> {
      if (playWhenReady && onPlayPressed()) return Futures.immediateVoidFuture()
      nativeCommand(if (playWhenReady) 0 else 1)
      return Futures.immediateVoidFuture()
    }

    // The queue lives in Music Assistant; items from Media3 (resumption) change nothing.
    override fun handleSetMediaItems(
      mediaItems: MutableList<MediaItem>,
      startIndex: Int,
      startPositionMs: Long,
    ): ListenableFuture<*> = Futures.immediateVoidFuture()

    override fun handlePrepare(): ListenableFuture<*> = Futures.immediateVoidFuture()

    override fun handleSeek(mediaItemIndex: Int, positionMs: Long, seekCommand: Int): ListenableFuture<*> {
      when (seekCommand) {
        Player.COMMAND_SEEK_TO_NEXT, Player.COMMAND_SEEK_TO_NEXT_MEDIA_ITEM -> nativeCommand(2)
        Player.COMMAND_SEEK_TO_PREVIOUS, Player.COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM -> nativeCommand(3)
      }
      return Futures.immediateVoidFuture()
    }
  }

  companion object {
    private const val TAG = "PlaybackService"
    // Same id and channel as Media3's DefaultMediaNotificationProvider.
    private const val NOTIFICATION_ID = 1001
    private const val CHANNEL_ID = "default_channel_id"

    @JvmStatic external fun nativeStart(context: Context, filesDir: String, name: String, device: String): Boolean
    @JvmStatic external fun nativeSetVolume(percent: Int)
    @JvmStatic external fun nativeLocalMute(muted: Boolean)
    @JvmStatic external fun nativeGrouped(): Int
    @JvmStatic external fun nativeStop()
    @JvmStatic external fun nativeLog(message: String)

    /** Into Android's log and the app's own long log (see applog.rs). */
    fun note(message: String) {
      Log.i(TAG, message)
      try { nativeLog(message) } catch (e: UnsatisfiedLinkError) {}
    }
    @JvmStatic external fun nativeRemotes(): String
    @JvmStatic external fun nativeRemoteCommand(entityId: String, action: String, value: Double)
    const val EXTRA_CONTROL = "de.madisonmedia.cloudless.mixtape.CONTROL"
    private const val REMOTE_CHANNEL_ID = "remote_speakers"
    private const val REMOTE_NOTIFICATION_BASE = 0x20000
    private const val REMOTE_PAUSE_KEEP_MS = 10 * 60 * 1000L
    private const val PAUSE_KEEP_MS = 30 * 60 * 1000L
    // "Always": a year. Media3 lets go at once for 0, and Long.MAX_VALUE overflows its timer.
    private const val PAUSE_KEEP_ALWAYS_MS = 365L * 24 * 60 * 60 * 1000
    @JvmStatic external fun nativeStatus(): String
    @JvmStatic external fun nativeCommand(cmd: Int)
    @JvmStatic external fun nativeNetworkChanged()
  }
}
