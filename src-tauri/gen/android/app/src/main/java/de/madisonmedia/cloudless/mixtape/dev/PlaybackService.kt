package de.madisonmedia.cloudless.mixtape.dev

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.content.Intent
import android.content.pm.ServiceInfo
import android.media.AudioAttributes
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.util.Log
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.SimpleBasePlayer
import androidx.media3.common.util.UnstableApi
import androidx.media3.session.MediaSession
import androidx.media3.session.MediaSessionService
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
    val name = "Pixel (Mixtape App)"
    if (!nativeStart(filesDir.absolutePath, name, Build.MODEL)) {
      Log.e(TAG, "core did not start")
    }
    watchNetwork()
    val p = CorePlayer(Looper.getMainLooper(), ::onPlayingChanged)
    player = p
    session = MediaSession.Builder(this, p).build()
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
          Log.i(TAG, "default network changed")
          nativeNetworkChanged()
        }
        initialized = true
      }
      override fun onLost(network: Network) {
        if (network == current) {
          Log.i(TAG, "default network lost")
          current = null
          nativeNetworkChanged()
        }
      }
    }
    cm.registerDefaultNetworkCallback(callback)
    networkCallback = callback
  }

  // --- Audio focus -------------------------------------------------------------------------
  // Since Android 12 an app playing without focus is muted when another app takes it.
  // Prototype policy: lasting loss pauses (in MA, i.e. the whole group), transient loss pauses
  // and resumes afterwards, ducking is left to the system.
  private var focusRequest: AudioFocusRequest? = null
  private var resumeOnGain = false
  private var destroyed = false

  private val focusListener = AudioManager.OnAudioFocusChangeListener { change ->
    if (destroyed) return@OnAudioFocusChangeListener
    when (change) {
      AudioManager.AUDIOFOCUS_LOSS -> {
        Log.i(TAG, "audio focus lost, pausing")
        resumeOnGain = false
        nativeCommand(1)
      }
      AudioManager.AUDIOFOCUS_LOSS_TRANSIENT -> {
        Log.i(TAG, "audio focus lost transiently, pausing")
        resumeOnGain = true
        nativeCommand(1)
      }
      AudioManager.AUDIOFOCUS_GAIN -> {
        if (resumeOnGain) {
          Log.i(TAG, "audio focus regained, resuming")
          resumeOnGain = false
          nativeCommand(0)
        }
      }
    }
  }

  private fun onPlayingChanged(playing: Boolean) {
    val audioManager = getSystemService(AudioManager::class.java)
    if (playing) {
      resumeOnGain = false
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
      val result = audioManager.requestAudioFocus(request)
      Log.i(TAG, "audio focus request: $result")
    } else if (!resumeOnGain) {
      focusRequest?.let { audioManager.abandonAudioFocusRequest(it) }
    }
  }

  override fun onGetSession(controllerInfo: MediaSession.ControllerInfo): MediaSession? = session

  override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
    super.onStartCommand(intent, flags, startId)
    ensureForeground()
    // Not sticky: without the Activity the Rust side has no Android context (see android.rs).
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
    val notification = Notification.Builder(this, CHANNEL_ID)
      .setSmallIcon(R.mipmap.ic_launcher)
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
      Log.e(TAG, "startForeground failed: $e")
    }
  }

  // Stay in the foreground while paused, so the Sendspin connection survives (goal 12).
  override fun onUpdateNotification(session: MediaSession, startInForegroundRequired: Boolean) {
    super.onUpdateNotification(session, true)
  }

  // Media3 stops the service when the app is swiped away; we keep playing (goal 12).
  override fun onTaskRemoved(rootIntent: Intent?) {
    Log.i(TAG, "task removed, service keeps running")
  }

  override fun onDestroy() {
    Log.i(TAG, "service destroyed")
    destroyed = true
    focusRequest?.let { getSystemService(AudioManager::class.java).abandonAudioFocusRequest(it) }
    focusRequest = null
    networkCallback?.let { getSystemService(ConnectivityManager::class.java).unregisterNetworkCallback(it) }
    networkCallback = null
    player?.stopPolling()
    session?.release()
    player?.release()
    session = null
    player = null
    super.onDestroy()
  }

  /** Mirrors the core's status; commands go back to the core. */
  private class CorePlayer(
    looper: Looper,
    private val onPlayingChanged: (Boolean) -> Unit,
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
          invalidateState()
        } catch (e: Exception) {
          Log.w(TAG, "status: $e")
        }
        handler.postDelayed(this, 500)
      }
    }

    init {
      handler.post(poll)
    }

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
        )
        .build()
      return State.Builder()
        .setAvailableCommands(commands)
        .setPlaylist(listOf(item))
        .setPlaybackState(Player.STATE_READY)
        .setPlayWhenReady(playing, Player.PLAY_WHEN_READY_CHANGE_REASON_REMOTE)
        .setContentPositionMs(status.optLong("position_ms", 0))
        .build()
    }

    override fun handleSetPlayWhenReady(playWhenReady: Boolean): ListenableFuture<*> {
      nativeCommand(if (playWhenReady) 0 else 1)
      return Futures.immediateVoidFuture()
    }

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

    @JvmStatic external fun nativeStart(filesDir: String, name: String, device: String): Boolean
    @JvmStatic external fun nativeStatus(): String
    @JvmStatic external fun nativeCommand(cmd: Int)
    @JvmStatic external fun nativeNetworkChanged()
  }
}
